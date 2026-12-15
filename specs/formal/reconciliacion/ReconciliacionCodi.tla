------------------------- MODULE ReconciliacionCodi -------------------------
(*
 * Especificacion formal TLA+ de la maquina de estados de reconciliacion CoDi V3
 * en DynamoDB single-table + Pey + Shopify outbox/restock.
 *
 * Trazabilidad directa al codigo Python en src/shopify_codi/:
 *   - domain/models.py: OrderStatus, AttemptStatus, ShopifySyncStatus, LedgerStatus
 *   - storage/dynamo_repo.py: reserve_attempt, transition_attempt_*, expire_attempt,
 *       supersede_attempt, cancel_order, apply_verified_payment, claim_shopify_sync,
 *       complete_shopify_sync, fail_shopify_sync, mark_order_expired_if_unpaid,
 *       complete_shopify_restock, fail_shopify_restock
 *   - services/checkout_service.py: _reserve_and_dispatch, fallback tras FAILED_PRE_SEND
 *   - services/reconciliation_service.py: process_pey_webhook, _apply_verified_tx_poll,
 *       sweep_bulk_transactions, sync_shopify_order_if_needed,
 *       _maybe_cancel_expired_unpaid_order
 *   - pey/client.py: verify_transaction_against_attempt
 *
 * Todos los montos se expresan en unidades discretas MXN (sin simbolo de divisa).
 *)

EXTENDS Integers, FiniteSets, TLC

CONSTANTS
    AttemptIds,           \* Conjunto finito de IDs de intento (ej. {a1, a2})
    TxIds,                \* Conjunto finito de IDs de transaccion Pey (ej. {t1, t2, t3})
    Workers,              \* Conjunto finito de workers concurrentes (ej. {w1, w2})
    ExpectedAmount,       \* Monto esperado de la orden en unidades discretas (> 0)
    OverpaymentTolerance, \* Tolerancia de sobrepago (>= 0)
    MaxSyncAttempts,      \* Cota finita de reintentos de sincronizacion Shopify
    MaxOrderVersion,      \* Cota superior de version de Order para TypeOK
    NULL                  \* Valor modelo nulo

ASSUME ExpectedAmount \in Nat /\ ExpectedAmount > 0
ASSUME OverpaymentTolerance \in Nat
ASSUME MaxSyncAttempts \in Nat /\ MaxSyncAttempts >= 1
ASSUME MaxOrderVersion \in Nat /\ MaxOrderVersion >= 10

OrderStatuses == {
    "PENDING_PAYMENT", "CODI_ISSUED", "PARTIALLY_PAID",
    "PAID", "NEEDS_REVIEW", "CANCELLED", "EXPIRED"
}

AttemptStatuses == {
    "UNALLOCATED", "RESERVED", "IN_FLIGHT", "AWAITING_PAYMENT",
    "OUTCOME_UNKNOWN", "PAID", "FAILED_PRE_SEND", "EXPIRED", "SUPERSEDED"
}

ActiveAttemptStatuses == {
    "RESERVED", "IN_FLIGHT", "AWAITING_PAYMENT", "OUTCOME_UNKNOWN"
}

ReplaceableAttemptStatuses == {
    "FAILED_PRE_SEND", "EXPIRED", "SUPERSEDED", "PAID"
}

Channels == {"NONE", "QR", "PN", "PAYMENT_LINK"}
SyncStatuses == {"NOT_READY", "PENDING_SYNC", "SYNCING", "SYNCED", "SYNC_FAILED"}
RestockStatuses == {"NONE", "PENDING_RESTOCK", "RESTOCKED", "RESTOCK_FAILED"}
LedgerStatuses == {"NONE", "APPLIED", "IN_REVIEW"}
ReviewReasons == {
    "NONE", "OVERPAYMENT", "LATE_PAYMENT_AFTER_EXPIRY",
    "BANK_ACCOUNT_MISMATCH", "AMOUNT_MISMATCH"
}

MaxTxAmount == ExpectedAmount + 1
MaxPaidAmount == Cardinality(TxIds) * MaxTxAmount

VARIABLES
    orderStatus,       \* Order.status
    activeAttempt,     \* Order.active_attempt_id \in AttemptIds \cup {NULL}
    paidAmount,        \* Order.paid_amount_centavos (suma acumulada en unidades)
    orderVersion,      \* Order.version (optimistic locking)
    reviewReason,      \* Order.review_reason
    syncStatus,        \* Order.shopify_sync_status
    syncAttempts,      \* Order.shopify_sync_attempts
    syncOwner,         \* Worker con lease vigente de sync (Workers \cup {NULL})
    shopifyMarkedPaid, \* Order.shopify_marked_paid
    markPaidCalls,     \* Contador de invocaciones reales orderMarkAsPaid
    restockStatus,     \* Order.shopify_restock_status
    orderCancelCalls,  \* Contador de invocaciones reales orderCancel(restock=True)
    attempts,          \* Mapa AttemptIds -> registro de Attempt
    ledger,            \* Tabla global PEY_TX#<tx_id> -> registro de Ledger
    workerSyncClaim,   \* Estado local en memoria de cada worker en sync_shopify_order_if_needed
    workerRestockClaim,\* Estado local en memoria de cada worker en _maybe_cancel_expired_unpaid_order
    badMarkPaid,       \* Bandera de observabilidad: TRUE si orderMarkAsPaid fuera de PAID
    badRestock         \* Bandera de observabilidad: TRUE si orderCancel/restock tras pago

vars == <<
    orderStatus, activeAttempt, paidAmount, orderVersion, reviewReason,
    syncStatus, syncAttempts, syncOwner, shopifyMarkedPaid, markPaidCalls,
    restockStatus, orderCancelCalls, attempts, ledger,
    workerSyncClaim, workerRestockClaim, badMarkPaid, badRestock
>>

\* Suma determinista y conmutativa sobre el conjunto finito TxIds (compatible con SYMMETRY).
RECURSIVE SumLedger(_)
SumLedger(S) ==
    IF S = {} THEN 0
    ELSE LET t == CHOOSE x \in S : TRUE
         IN (IF ledger[t].present THEN ledger[t].amount ELSE 0) + SumLedger(S \ {t})

ActiveAttempts ==
    {a \in AttemptIds : attempts[a].status \in ActiveAttemptStatuses}

NoWorkerClaims ==
    \A w \in Workers : ~workerSyncClaim[w].claimed /\ ~workerRestockClaim[w].active

Symmetry ==
    Permutations(AttemptIds) \cup Permutations(TxIds) \cup Permutations(Workers)

-----------------------------------------------------------------------------
(* Invariante de tipos *)

TypeOK ==
    /\ orderStatus \in OrderStatuses
    /\ activeAttempt \in AttemptIds \cup {NULL}
    /\ paidAmount \in 0..MaxPaidAmount
    /\ orderVersion \in 1..MaxOrderVersion
    /\ reviewReason \in ReviewReasons
    /\ syncStatus \in SyncStatuses
    /\ syncAttempts \in 0..MaxSyncAttempts
    /\ syncOwner \in Workers \cup {NULL}
    /\ shopifyMarkedPaid \in BOOLEAN
    /\ markPaidCalls \in 0..MaxSyncAttempts
    /\ restockStatus \in RestockStatuses
    /\ orderCancelCalls \in 0..1
    /\ attempts \in [AttemptIds -> [
            status: AttemptStatuses,
            channel: Channels,
            isMultiple: BOOLEAN,
            requestedAmount: 0..ExpectedAmount
       ]]
    /\ ledger \in [TxIds -> [
            present: BOOLEAN,
            status: LedgerStatuses,
            amount: 0..MaxTxAmount
       ]]
    /\ workerSyncClaim \in [Workers -> [
            claimed: BOOLEAN,
            version: 0..MaxOrderVersion,
            phase: {"IDLE", "CLAIMED", "HTTP_OK", "HTTP_FAIL"}
       ]]
    /\ workerRestockClaim \in [Workers -> [
            active: BOOLEAN,
            httpDone: BOOLEAN
       ]]
    /\ badMarkPaid \in BOOLEAN
    /\ badRestock \in BOOLEAN

-----------------------------------------------------------------------------
(* Estado inicial *)

Init ==
    /\ orderStatus = "PENDING_PAYMENT"
    /\ activeAttempt = NULL
    /\ paidAmount = 0
    /\ orderVersion = 1
    /\ reviewReason = "NONE"
    /\ syncStatus = "NOT_READY"
    /\ syncAttempts = 0
    /\ syncOwner = NULL
    /\ shopifyMarkedPaid = FALSE
    /\ markPaidCalls = 0
    /\ restockStatus = "NONE"
    /\ orderCancelCalls = 0
    /\ attempts = [a \in AttemptIds |-> [
            status |-> "UNALLOCATED",
            channel |-> "NONE",
            isMultiple |-> FALSE,
            requestedAmount |-> 0
       ]]
    /\ ledger = [t \in TxIds |-> [
            present |-> FALSE,
            status |-> "NONE",
            amount |-> 0
       ]]
    /\ workerSyncClaim = [w \in Workers |-> [
            claimed |-> FALSE,
            version |-> 0,
            phase |-> "IDLE"
       ]]
    /\ workerRestockClaim = [w \in Workers |-> [
            active |-> FALSE,
            httpDone |-> FALSE
       ]]
    /\ badMarkPaid = FALSE
    /\ badRestock = FALSE

-----------------------------------------------------------------------------
(* Ciclo de vida de Attempt y Checkout (dynamo_repo.py + checkout_service.py) *)

\* TransactWriteItems atomico: Put Attempt + Update Order + ConditionCheck sobre Attempt previo.
ReserveAttempt(a, channel, reqAmt, isMultiple) ==
    /\ a \in AttemptIds
    /\ attempts[a].status = "UNALLOCATED"
    /\ orderStatus \in {"PENDING_PAYMENT", "CODI_ISSUED", "PARTIALLY_PAID"}
    /\ (IF activeAttempt = NULL THEN TRUE ELSE attempts[activeAttempt].status \in ReplaceableAttemptStatuses)
    /\ LET remaining == ExpectedAmount - paidAmount IN
       /\ remaining > 0
       /\ reqAmt \in 1..remaining
    /\ channel \in {"QR", "PN", "PAYMENT_LINK"}
    /\ isMultiple \in (IF channel = "PAYMENT_LINK" THEN BOOLEAN ELSE {FALSE})
    /\ orderVersion < MaxOrderVersion
    /\ attempts' = [attempts EXCEPT ![a] = [
            status |-> "RESERVED",
            channel |-> channel,
            isMultiple |-> isMultiple,
            requestedAmount |-> reqAmt
       ]]
    /\ activeAttempt' = a
    /\ orderStatus' = IF orderStatus = "PARTIALLY_PAID" THEN "PARTIALLY_PAID" ELSE "CODI_ISSUED"
    /\ orderVersion' = orderVersion + 1
    /\ UNCHANGED <<
            paidAmount, reviewReason, syncStatus, syncAttempts, syncOwner,
            shopifyMarkedPaid, markPaidCalls, restockStatus, orderCancelCalls,
            ledger, workerSyncClaim, workerRestockClaim, badMarkPaid, badRestock
       >>

\* UpdateItem RESERVED -> IN_FLIGHT antes de invocar POST a Pey.
StartInFlight(a) ==
    /\ attempts[a].status = "RESERVED"
    /\ attempts' = [attempts EXCEPT ![a].status = "IN_FLIGHT"]
    /\ UNCHANGED <<
            orderStatus, activeAttempt, paidAmount, orderVersion, reviewReason,
            syncStatus, syncAttempts, syncOwner, shopifyMarkedPaid, markPaidCalls,
            restockStatus, orderCancelCalls, ledger, workerSyncClaim,
            workerRestockClaim, badMarkPaid, badRestock
       >>

\* UpdateItem IN_FLIGHT -> AWAITING_PAYMENT (cuando un webhook ya lo puso PAID, DDB rechaza y re-lee PAID).
PeyAckAwaiting(a) ==
    /\ attempts[a].status = "IN_FLIGHT"
    /\ attempts' = [attempts EXCEPT ![a].status = "AWAITING_PAYMENT"]
    /\ UNCHANGED <<
            orderStatus, activeAttempt, paidAmount, orderVersion, reviewReason,
            syncStatus, syncAttempts, syncOwner, shopifyMarkedPaid, markPaidCalls,
            restockStatus, orderCancelCalls, ledger, workerSyncClaim,
            workerRestockClaim, badMarkPaid, badRestock
       >>

\* UpdateItem IN_FLIGHT -> OUTCOME_UNKNOWN tras timeout/5xx de Pey (bloquea nuevos ReserveAttempt).
PeyTimeoutUnknown(a) ==
    /\ attempts[a].status = "IN_FLIGHT"
    /\ attempts' = [attempts EXCEPT ![a].status = "OUTCOME_UNKNOWN"]
    /\ UNCHANGED <<
            orderStatus, activeAttempt, paidAmount, orderVersion, reviewReason,
            syncStatus, syncAttempts, syncOwner, shopifyMarkedPaid, markPaidCalls,
            restockStatus, orderCancelCalls, ledger, workerSyncClaim,
            workerRestockClaim, badMarkPaid, badRestock
       >>

\* UpdateItem IN_FLIGHT -> FAILED_PRE_SEND tras 4xx no reintentable (habilita fallback QR).
PeyFailPreSend(a) ==
    /\ attempts[a].status = "IN_FLIGHT"
    /\ attempts' = [attempts EXCEPT ![a].status = "FAILED_PRE_SEND"]
    /\ UNCHANGED <<
            orderStatus, activeAttempt, paidAmount, orderVersion, reviewReason,
            syncStatus, syncAttempts, syncOwner, shopifyMarkedPaid, markPaidCalls,
            restockStatus, orderCancelCalls, ledger, workerSyncClaim,
            workerRestockClaim, badMarkPaid, badRestock
       >>

\* Reemplazo controlado solo desde RESERVED o AWAITING_PAYMENT (nunca IN_FLIGHT ni OUTCOME_UNKNOWN).
SupersedeAttempt(a) ==
    /\ attempts[a].status \in {"RESERVED", "AWAITING_PAYMENT"}
    /\ attempts' = [attempts EXCEPT ![a].status = "SUPERSEDED"]
    /\ UNCHANGED <<
            orderStatus, activeAttempt, paidAmount, orderVersion, reviewReason,
            syncStatus, syncAttempts, syncOwner, shopifyMarkedPaid, markPaidCalls,
            restockStatus, orderCancelCalls, ledger, workerSyncClaim,
            workerRestockClaim, badMarkPaid, badRestock
       >>

\* Expiracion por TTL adaptativo o evento EXPIRED/CANCELLED de Payment Link.
ExpireAttempt(a) ==
    /\ attempts[a].status \in ActiveAttemptStatuses
    /\ attempts' = [attempts EXCEPT ![a].status = "EXPIRED"]
    /\ UNCHANGED <<
            orderStatus, activeAttempt, paidAmount, orderVersion, reviewReason,
            syncStatus, syncAttempts, syncOwner, shopifyMarkedPaid, markPaidCalls,
            restockStatus, orderCancelCalls, ledger, workerSyncClaim,
            workerRestockClaim, badMarkPaid, badRestock
       >>

\* Webhook Shopify orders/cancelled: solo cancela orden abierta; nunca toca PAID/NEEDS_REVIEW/EXPIRED.
CancelOrder ==
    /\ orderStatus \in {"PENDING_PAYMENT", "CODI_ISSUED", "PARTIALLY_PAID"}
    /\ orderVersion < MaxOrderVersion
    /\ orderStatus' = "CANCELLED"
    /\ orderVersion' = orderVersion + 1
    /\ UNCHANGED <<
            activeAttempt, paidAmount, reviewReason, syncStatus, syncAttempts,
            syncOwner, shopifyMarkedPaid, markPaidCalls, restockStatus,
            orderCancelCalls, attempts, ledger, workerSyncClaim,
            workerRestockClaim, badMarkPaid, badRestock
       >>

-----------------------------------------------------------------------------
(* Aplicacion atomica de pago verificado (TransactWriteItems PEY_TX# + Order + Attempt) *)

ApplyVerifiedPayment(t, a, amt, src, bankMismatch) ==
    /\ t \in TxIds
    /\ a \in AttemptIds
    /\ amt \in 1..MaxTxAmount
    /\ src \in {"webhook", "poll", "bulk"}
    /\ bankMismatch \in BOOLEAN
    /\ attempts[a].status /= "UNALLOCATED"
    \* ConditionExpression: attribute_not_exists(PK) en PEY_TX#<tx_id>.
    /\ ~ledger[t].present
    /\ paidAmount + amt <= MaxPaidAmount
    /\ orderVersion < MaxOrderVersion
    /\ LET
        \* Reglas verify_transaction_against_attempt (pey/client.py)
        forcedReview ==
            IF bankMismatch THEN "BANK_ACCOUNT_MISMATCH"
            ELSE IF amt > attempts[a].requestedAmount + OverpaymentTolerance THEN "OVERPAYMENT"
            ELSE IF ~attempts[a].isMultiple /\ amt < attempts[a].requestedAmount THEN "AMOUNT_MISMATCH"
            ELSE "NONE"
        \* Reglas apply_verified_payment (dynamo_repo.py)
        effReview ==
            IF forcedReview /= "NONE" THEN forcedReview
            ELSE IF attempts[a].status \in {"EXPIRED", "SUPERSEDED", "FAILED_PRE_SEND"}
                    \/ orderStatus \in {"EXPIRED", "CANCELLED"}
                 THEN "LATE_PAYMENT_AFTER_EXPIRY"
            ELSE IF attempts[a].status = "PAID" THEN "OVERPAYMENT"
            ELSE IF paidAmount + amt > ExpectedAmount + OverpaymentTolerance THEN "OVERPAYMENT"
            ELSE "NONE"
        newPaid == paidAmount + amt
        newLedgerStatus ==
            IF effReview /= "NONE" THEN "IN_REVIEW" ELSE "APPLIED"
        newOrderStatus ==
            IF effReview /= "NONE" \/ orderStatus = "NEEDS_REVIEW" THEN "NEEDS_REVIEW"
            ELSE IF newPaid >= ExpectedAmount THEN "PAID"
            ELSE "PARTIALLY_PAID"
        setPendingSync ==
            /\ effReview = "NONE"
            /\ orderStatus /= "NEEDS_REVIEW"
            /\ newOrderStatus = "PAID"
            /\ ~shopifyMarkedPaid
            /\ syncStatus /= "SYNCED"
        keepAttemptOpen ==
            /\ effReview = "NONE"
            /\ orderStatus /= "NEEDS_REVIEW"
            /\ attempts[a].isMultiple
            /\ newPaid < ExpectedAmount
        newAttemptStatus ==
            IF effReview /= "NONE" THEN
                IF attempts[a].status \in ActiveAttemptStatuses THEN
                    IF effReview = "LATE_PAYMENT_AFTER_EXPIRY" THEN "EXPIRED" ELSE "PAID"
                ELSE attempts[a].status
            ELSE IF orderStatus = "NEEDS_REVIEW" THEN "PAID"
            ELSE IF keepAttemptOpen THEN "AWAITING_PAYMENT"
            ELSE "PAID"
       IN
        /\ ledger' = [ledger EXCEPT ![t] = [
                present |-> TRUE,
                status |-> newLedgerStatus,
                amount |-> amt
           ]]
        /\ paidAmount' = newPaid
        /\ orderStatus' = newOrderStatus
        /\ orderVersion' = orderVersion + 1
        /\ reviewReason' = IF effReview /= "NONE" THEN effReview ELSE reviewReason
        \* Endurecimiento M1: limpiar SYNCING/PENDING_SYNC/lease al pasar a NEEDS_REVIEW si ~shopifyMarkedPaid,
        \* preservando shopifyMarkedPaid=TRUE / syncStatus=SYNCED en sobrepago post-sync.
        /\ syncStatus' =
            IF setPendingSync THEN "PENDING_SYNC"
            ELSE IF (effReview /= "NONE" \/ orderStatus = "NEEDS_REVIEW") /\ ~shopifyMarkedPaid THEN "NOT_READY"
            ELSE syncStatus
        /\ syncOwner' =
            IF setPendingSync \/ ((effReview /= "NONE" \/ orderStatus = "NEEDS_REVIEW") /\ ~shopifyMarkedPaid)
            THEN NULL
            ELSE syncOwner
        \* Endurecimiento M1: limpiar PENDING_RESTOCK al recibir pago tardio en EXPIRED,
        \* preservando RESTOCKED si el restock ya concluyo antes del pago tardio.
        /\ restockStatus' =
            IF orderStatus = "EXPIRED" /\ restockStatus = "PENDING_RESTOCK" THEN "NONE"
            ELSE restockStatus
        /\ attempts' = [attempts EXCEPT ![a].status = newAttemptStatus]
    /\ UNCHANGED <<
            activeAttempt, syncAttempts, shopifyMarkedPaid, markPaidCalls,
            orderCancelCalls, workerSyncClaim, workerRestockClaim, badMarkPaid, badRestock
       >>

-----------------------------------------------------------------------------
(* Outbox Shopify Sync (claim_shopify_sync -> fresh read -> orderMarkAsPaid -> complete/fail) *)

ClaimShopifySync(w) ==
    /\ w \in Workers
    /\ ~workerSyncClaim[w].claimed
    /\ orderStatus = "PAID"
    /\ ~shopifyMarkedPaid
    \* PENDING_SYNC / SYNC_FAILED o robo de lease expirado en SYNCING
    /\ syncStatus \in {"PENDING_SYNC", "SYNC_FAILED", "SYNCING"}
    /\ syncAttempts < MaxSyncAttempts
    /\ orderVersion < MaxOrderVersion
    /\ syncStatus' = "SYNCING"
    /\ syncAttempts' = syncAttempts + 1
    /\ syncOwner' = w
    /\ orderVersion' = orderVersion + 1
    /\ workerSyncClaim' = [workerSyncClaim EXCEPT ![w] = [
            claimed |-> TRUE,
            version |-> orderVersion + 1,
            phase |-> "CLAIMED"
       ]]
    /\ UNCHANGED <<
            orderStatus, activeAttempt, paidAmount, reviewReason, shopifyMarkedPaid,
            markPaidCalls, restockStatus, orderCancelCalls, attempts, ledger,
            workerRestockClaim, badMarkPaid, badRestock
       >>

\* Re-lectura consistente previa a draftOrderComplete / orderMarkAsPaid (reconciliation_service.py M1).
InvokeShopifyMarkPaidOk(w) ==
    /\ w \in Workers
    /\ workerSyncClaim[w].claimed
    /\ workerSyncClaim[w].phase = "CLAIMED"
    /\ IF orderStatus = "PAID"
          /\ ~shopifyMarkedPaid
          /\ orderVersion = workerSyncClaim[w].version
          /\ syncStatus = "SYNCING"
       THEN
          /\ badMarkPaid' = (badMarkPaid \/ ~(orderStatus = "PAID"
                                               /\ paidAmount >= ExpectedAmount
                                               /\ paidAmount <= ExpectedAmount + OverpaymentTolerance))
          /\ markPaidCalls' = markPaidCalls + 1
          /\ workerSyncClaim' = [workerSyncClaim EXCEPT ![w].phase = "HTTP_OK"]
       ELSE
          /\ workerSyncClaim' = [workerSyncClaim EXCEPT ![w] = [
                  claimed |-> FALSE, version |-> 0, phase |-> "IDLE"
             ]]
          /\ UNCHANGED <<badMarkPaid, markPaidCalls>>
    /\ UNCHANGED <<
            orderStatus, activeAttempt, paidAmount, orderVersion, reviewReason,
            syncStatus, syncAttempts, syncOwner, shopifyMarkedPaid,
            restockStatus, orderCancelCalls, attempts, ledger,
            workerRestockClaim, badRestock
       >>

InvokeShopifyMarkPaidFail(w) ==
    /\ w \in Workers
    /\ workerSyncClaim[w].claimed
    /\ workerSyncClaim[w].phase = "CLAIMED"
    /\ IF orderStatus = "PAID"
          /\ ~shopifyMarkedPaid
          /\ orderVersion = workerSyncClaim[w].version
          /\ syncStatus = "SYNCING"
       THEN
          /\ badMarkPaid' = (badMarkPaid \/ ~(orderStatus = "PAID"
                                               /\ paidAmount >= ExpectedAmount
                                               /\ paidAmount <= ExpectedAmount + OverpaymentTolerance))
          /\ markPaidCalls' = markPaidCalls + 1
          /\ workerSyncClaim' = [workerSyncClaim EXCEPT ![w].phase = "HTTP_FAIL"]
       ELSE
          /\ workerSyncClaim' = [workerSyncClaim EXCEPT ![w] = [
                  claimed |-> FALSE, version |-> 0, phase |-> "IDLE"
             ]]
          /\ UNCHANGED <<badMarkPaid, markPaidCalls>>
    /\ UNCHANGED <<
            orderStatus, activeAttempt, paidAmount, orderVersion, reviewReason,
            syncStatus, syncAttempts, syncOwner, shopifyMarkedPaid,
            restockStatus, orderCancelCalls, attempts, ledger,
            workerRestockClaim, badRestock
       >>

\* ConditionExpression M1 en complete_shopify_sync: #s = :paid AND shopify_sync_status = :syncing AND #v = :expected_v
CommitShopifySyncSuccess(w) ==
    /\ w \in Workers
    /\ workerSyncClaim[w].claimed
    /\ workerSyncClaim[w].phase = "HTTP_OK"
    /\ IF orderStatus = "PAID"
          /\ syncStatus = "SYNCING"
          /\ orderVersion = workerSyncClaim[w].version
          /\ orderVersion < MaxOrderVersion
       THEN
          /\ syncStatus' = "SYNCED"
          /\ shopifyMarkedPaid' = TRUE
          /\ syncOwner' = NULL
          /\ orderVersion' = orderVersion + 1
       ELSE
          /\ UNCHANGED <<syncStatus, shopifyMarkedPaid, syncOwner, orderVersion>>
    /\ workerSyncClaim' = [workerSyncClaim EXCEPT ![w] = [
            claimed |-> FALSE, version |-> 0, phase |-> "IDLE"
       ]]
    /\ UNCHANGED <<
            orderStatus, activeAttempt, paidAmount, reviewReason, syncAttempts,
            markPaidCalls, restockStatus, orderCancelCalls, attempts, ledger,
            workerRestockClaim, badMarkPaid, badRestock
       >>

\* ConditionExpression M1 en fail_shopify_sync: #s = :paid AND shopify_sync_status = :syncing AND #v = :expected_v
CommitShopifySyncFail(w) ==
    /\ w \in Workers
    /\ workerSyncClaim[w].claimed
    /\ workerSyncClaim[w].phase = "HTTP_FAIL"
    /\ IF orderStatus = "PAID"
          /\ syncStatus = "SYNCING"
          /\ orderVersion = workerSyncClaim[w].version
          /\ orderVersion < MaxOrderVersion
       THEN
          /\ syncStatus' = "SYNC_FAILED"
          /\ syncOwner' = NULL
          /\ orderVersion' = orderVersion + 1
       ELSE
          /\ UNCHANGED <<syncStatus, syncOwner, orderVersion>>
    /\ workerSyncClaim' = [workerSyncClaim EXCEPT ![w] = [
            claimed |-> FALSE, version |-> 0, phase |-> "IDLE"
       ]]
    /\ UNCHANGED <<
            orderStatus, activeAttempt, paidAmount, reviewReason, syncAttempts,
            shopifyMarkedPaid, markPaidCalls, restockStatus, orderCancelCalls,
            attempts, ledger, workerRestockClaim, badMarkPaid, badRestock
       >>

-----------------------------------------------------------------------------
(* Expiracion de orden no pagada y restock (mark_order_expired_if_unpaid + orderCancel) *)

ExpireUnpaidOrder(w) ==
    /\ w \in Workers
    /\ ~workerRestockClaim[w].active
    /\ orderStatus \in {"PENDING_PAYMENT", "CODI_ISSUED"}
    /\ paidAmount = 0
    /\ ~shopifyMarkedPaid
    /\ (IF activeAttempt = NULL THEN FALSE ELSE attempts[activeAttempt].status = "EXPIRED")
    /\ orderVersion < MaxOrderVersion
    /\ orderStatus' = "EXPIRED"
    /\ restockStatus' = "PENDING_RESTOCK"
    /\ orderVersion' = orderVersion + 1
    /\ workerRestockClaim' = [workerRestockClaim EXCEPT ![w] = [
            active |-> TRUE, httpDone |-> FALSE
       ]]
    /\ UNCHANGED <<
            activeAttempt, paidAmount, reviewReason, syncStatus, syncAttempts,
            syncOwner, shopifyMarkedPaid, markPaidCalls, orderCancelCalls,
            attempts, ledger, workerSyncClaim, badMarkPaid, badRestock
       >>

\* Re-lectura consistente previa a orderCancel(restock=True) (reconciliation_service.py M1).
InvokeShopifyOrderCancel(w) ==
    /\ w \in Workers
    /\ workerRestockClaim[w].active
    /\ ~workerRestockClaim[w].httpDone
    /\ IF orderStatus = "EXPIRED"
          /\ paidAmount = 0
          /\ restockStatus = "PENDING_RESTOCK"
          /\ orderCancelCalls < 1
       THEN
          /\ badRestock' = (badRestock \/ paidAmount > 0
                                       \/ orderStatus \in {"PAID", "PARTIALLY_PAID", "NEEDS_REVIEW"})
          /\ orderCancelCalls' = orderCancelCalls + 1
          /\ workerRestockClaim' = [workerRestockClaim EXCEPT ![w].httpDone = TRUE]
       ELSE
          /\ workerRestockClaim' = [workerRestockClaim EXCEPT ![w] = [
                  active |-> FALSE, httpDone |-> FALSE
             ]]
          /\ UNCHANGED <<badRestock, orderCancelCalls>>
    /\ UNCHANGED <<
            orderStatus, activeAttempt, paidAmount, orderVersion, reviewReason,
            syncStatus, syncAttempts, syncOwner, shopifyMarkedPaid, markPaidCalls,
            restockStatus, attempts, ledger, workerSyncClaim, badMarkPaid
       >>

\* ConditionExpression M1 en complete_shopify_restock / fail_shopify_restock:
\* #s = :expired AND paid_amount_centavos = :zero
CommitShopifyRestock(w, targetStatus) ==
    /\ w \in Workers
    /\ workerRestockClaim[w].active
    /\ workerRestockClaim[w].httpDone
    /\ targetStatus \in {"RESTOCKED", "RESTOCK_FAILED"}
    /\ IF orderStatus = "EXPIRED"
          /\ paidAmount = 0
          /\ orderVersion < MaxOrderVersion
          /\ ( (targetStatus = "RESTOCKED" /\ restockStatus \in {"PENDING_RESTOCK", "RESTOCK_FAILED"})
            \/ (targetStatus = "RESTOCK_FAILED" /\ restockStatus = "PENDING_RESTOCK") )
       THEN
          /\ restockStatus' = targetStatus
          /\ orderVersion' = orderVersion + 1
       ELSE
          /\ UNCHANGED <<restockStatus, orderVersion>>
    /\ workerRestockClaim' = [workerRestockClaim EXCEPT ![w] = [
            active |-> FALSE, httpDone |-> FALSE
       ]]
    /\ UNCHANGED <<
            orderStatus, activeAttempt, paidAmount, reviewReason, syncStatus,
            syncAttempts, syncOwner, shopifyMarkedPaid, markPaidCalls,
            orderCancelCalls, attempts, ledger, workerSyncClaim, badMarkPaid, badRestock
       >>

-----------------------------------------------------------------------------
(* Reposo terminal explicito para mantener habilitada la deteccion de deadlocks de TLC *)

TerminalQuiescent ==
    /\ ActiveAttempts = {}
    /\ NoWorkerClaims
    /\ orderStatus \in {"PAID", "CANCELLED", "EXPIRED", "NEEDS_REVIEW"}
    /\ (orderStatus = "PAID" =>
            (syncStatus = "SYNCED" \/ (syncStatus = "SYNC_FAILED" /\ syncAttempts = MaxSyncAttempts)))
    /\ (orderStatus = "EXPIRED" =>
            restockStatus \in {"NONE", "RESTOCKED", "RESTOCK_FAILED"})
    /\ (orderStatus \in {"CANCELLED", "NEEDS_REVIEW"} =>
            (syncStatus \in {"NOT_READY", "SYNCED"} /\ restockStatus \in {"NONE", "RESTOCKED", "RESTOCK_FAILED"}))

TerminalStutter ==
    /\ TerminalQuiescent
    /\ UNCHANGED vars

-----------------------------------------------------------------------------
(* Relacion de siguiente estado *)

Next ==
    \/ \E a \in AttemptIds, ch \in {"QR", "PN", "PAYMENT_LINK"}, amt \in 1..ExpectedAmount, m \in BOOLEAN :
           ReserveAttempt(a, ch, amt, m)
    \/ \E a \in AttemptIds :
           \/ StartInFlight(a)
           \/ PeyAckAwaiting(a)
           \/ PeyTimeoutUnknown(a)
           \/ PeyFailPreSend(a)
           \/ SupersedeAttempt(a)
           \/ ExpireAttempt(a)
    \/ CancelOrder
    \/ \E t \in TxIds, a \in AttemptIds, amt \in 1..MaxTxAmount, src \in {"webhook", "poll", "bulk"}, bm \in BOOLEAN :
           ApplyVerifiedPayment(t, a, amt, src, bm)
    \/ \E w \in Workers :
           \/ ClaimShopifySync(w)
           \/ InvokeShopifyMarkPaidOk(w)
           \/ InvokeShopifyMarkPaidFail(w)
           \/ CommitShopifySyncSuccess(w)
           \/ CommitShopifySyncFail(w)
           \/ ExpireUnpaidOrder(w)
           \/ InvokeShopifyOrderCancel(w)
           \/ \E rs \in {"RESTOCKED", "RESTOCK_FAILED"} : CommitShopifyRestock(w, rs)
    \/ TerminalStutter

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Los 5 invariantes obligatorios de seguridad (SPEC.md seccion 6.3) *)

NoDoubleCredit ==
    /\ paidAmount = SumLedger(TxIds)
    /\ \A t \in TxIds :
            ledger[t].present =>
                (ledger[t].status \in {"APPLIED", "IN_REVIEW"} /\ ledger[t].amount > 0)
    /\ (orderStatus /= "NEEDS_REVIEW" =>
            \A t \in TxIds : ledger[t].present => ledger[t].status = "APPLIED")

SingleActiveAttempt ==
    /\ Cardinality(ActiveAttempts) <= 1
    /\ (ActiveAttempts /= {} => ActiveAttempts = {activeAttempt})

MarkPaidOnlyWhenFullyPaid ==
    /\ ~badMarkPaid
    /\ (shopifyMarkedPaid => (paidAmount >= ExpectedAmount /\ orderStatus \in {"PAID", "NEEDS_REVIEW"}))
    /\ (syncStatus = "SYNCED" => shopifyMarkedPaid)
    /\ (orderStatus \in {"PENDING_PAYMENT", "CODI_ISSUED", "PARTIALLY_PAID", "CANCELLED", "EXPIRED"} =>
            (~shopifyMarkedPaid /\ syncStatus \notin {"PENDING_SYNC", "SYNCING", "SYNCED"}))
    /\ (orderStatus = "NEEDS_REVIEW" =>
            ((shopifyMarkedPaid /\ syncStatus = "SYNCED") \/ (~shopifyMarkedPaid /\ syncStatus = "NOT_READY")))

NoRestockAfterPayment ==
    /\ ~badRestock
    /\ (restockStatus = "PENDING_RESTOCK" => (orderStatus = "EXPIRED" /\ paidAmount = 0))
    /\ (restockStatus \in {"RESTOCKED", "RESTOCK_FAILED"} => orderStatus \in {"EXPIRED", "NEEDS_REVIEW"})

ExceptionsIsolated ==
    /\ (\A t \in TxIds : (ledger[t].present /\ ledger[t].status = "IN_REVIEW") =>
            (orderStatus = "NEEDS_REVIEW" /\ syncStatus \notin {"PENDING_SYNC", "SYNCING"}))
    /\ (orderStatus = "NEEDS_REVIEW" =>
            (/\ syncStatus /= "PENDING_SYNC"
             /\ ~badMarkPaid
             /\ ~badRestock
             /\ ((shopifyMarkedPaid /\ syncStatus = "SYNCED") \/ (~shopifyMarkedPaid /\ syncStatus = "NOT_READY"))))

=============================================================================
