# Reporte de Verificación Formal TLA+/TLC: Máquina de Estados de Reconciliación CoDi V3

> **Regla epistemológica y de formato:** Se distinguen explícitamente **`[HECHO]`** (resultado directo de ejecución del verificador TLC o inspección del código en `src/shopify_codi/`) y **`[SUPUESTO]`** (cotas finitas de modelado elegidas para exploración exhaustiva en TLC). Todas las cifras monetarias se expresan en unidades discretas `MXN` sin símbolo de divisa antes de montos.

---

## 1. Resumen ejecutivo y alcance

`[HECHO]` Se ejecutó la verificación formal mediante **TLA+ / TLC** (`TLC2 Version 2.19`) sobre la especificación *clean-room* [`ReconciliacionCodi.tla`](ReconciliacionCodi.tla) y la configuración [`ReconciliacionCodi.cfg`](ReconciliacionCodi.cfg), derivadas directamente de la implementación V3 del conector Shopify–Pey CoDi en `src/shopify_codi/`.

El modelo captura de forma concurrente e interleaving completo:
1. El ciclo de vida de `Order` (`PENDING_PAYMENT`, `CODI_ISSUED`, `PARTIALLY_PAID`, `PAID`, `NEEDS_REVIEW`, `CANCELLED`, `EXPIRED`).
2. El ciclo de vida de `Attempt` (`UNALLOCATED`, `RESERVED`, `IN_FLIGHT`, `AWAITING_PAYMENT`, `OUTCOME_UNKNOWN`, `PAID`, `FAILED_PRE_SEND`, `EXPIRED`, `SUPERSEDED`) y la unicidad de `active_attempt_id`.
3. La tabla de idempotencia global `PEY_TX#<tx_id>` (`APPLIED`, `IN_REVIEW`) bajo carreras entre *webhooks* duplicados/desordenados, sondeo individual (`GET /transaction/{id}`) y barrido masivo (`sweep_bulk_transactions`).
4. El *outbox* `RECONCILE#SHOPIFY_SYNC` (`NOT_READY`, `PENDING_SYNC`, `SYNCING`, `SYNCED`, `SYNC_FAILED`) con robo de *lease* entre múltiples *workers* antes de invocar `orderMarkAsPaid`.
5. La expiración por TTL adaptativo (`mark_order_expired_if_unpaid` -> `PENDING_RESTOCK` -> `orderCancel(restock=True)` -> `RESTOCKED` / `RESTOCK_FAILED`) y el aislamiento de excepciones (`OVERPAYMENT`, `LATE_PAYMENT_AFTER_EXPIRY`, `BANK_ACCOUNT_MISMATCH`, `AMOUNT_MISMATCH`).

**Resultado global `[HECHO]`:** TLC exploró exhaustivamente **`6,964,613` estados generados** (`377,178` estados distintos, profundidad máxima BFS `14`) con **`0` errores** en `TypeOK`, en los **5 invariantes obligatorios de seguridad** y en la detección de *deadlocks*.

El diagrama de estados equivalente se encuentra en [`chart.mmd`](chart.mmd).

---

## 2. Comando exacto de TLC y métricas verificadas

### 2.1 Comando ejecutado

Ejecutado desde `/Users/arianstoned/Developer/TAVI/work/shopify_codi_bounty/` utilizando el directorio temporal de scratch fuera del repositorio:

```bash
/usr/bin/java -XX:+UseParallelGC -cp /Users/arianstoned/Developer/TAVI/work/tlc/tla2tools-1.7.4.jar tlc2.TLC \
  -workers auto \
  -metadir /Users/arianstoned/.gemini/antigravity/scratch/teamwork_tmp/130c0ac6-8c47-4db4-9b65-1971df6f7eb2/tlc_states \
  -dump dot /Users/arianstoned/.gemini/antigravity/scratch/teamwork_tmp/130c0ac6-8c47-4db4-9b65-1971df6f7eb2/states.dot \
  -config specs/formal/reconciliacion/ReconciliacionCodi.cfg \
  specs/formal/reconciliacion/ReconciliacionCodi.tla
```

### 2.2 Métricas exactas reportadas por TLC `[HECHO]`

| Métrica de ejecución TLC | Valor verificado |
| --- | --- |
| **Motor y versión** | `TLC2 Version 2.19 of 08 August 2024 (rev: 5a47802)` |
| **Estrategia de búsqueda** | Breadth-First Search (BFS) completa, `8` *workers* en `8` núcleos (`fp 39`, semilla `-3726121962591640095`) |
| **Detección de *deadlocks*** | Habilitada por defecto (reposo terminal modelado explícitamente vía `TerminalQuiescent` / `TerminalStutter`) |
| **Estados iniciales** | `1` estado distinto |
| **Estados generados** | `6,964,613` |
| **Estados distintos encontrados** | `377,178` |
| **Estados pendientes en cola** | `0` (exploración exhaustiva terminada) |
| **Profundidad máxima del grafo de estados** | `14` |
| **Grado de salida (*outdegree*)** | Promedio `1`, mínimo `0`, máximo `16`, percentil 95 `6` |
| **Probabilidad estimada de colisión de huella (*fingerprint*)** | `1.3E-7` (optimista) / `2.9E-9` (basada en huellas reales) |
| **Duración total** | `05min 33s` (`2026-12-14 18:14:42` a `18:20:15`) |
| **Errores encontrados** | **`0`** |

---

## 3. Configuración acotada (`ReconciliacionCodi.cfg`)

Para hacer finito y exhaustivo el espacio de estados sin perder *interleavings* de concurrencia, [`ReconciliacionCodi.cfg`](ReconciliacionCodi.cfg) fija las siguientes constantes `[SUPUESTO]` y reducción por simetría:

| Constante / Directiva | Valor configurado | Propósito en el modelo acotado |
| --- | --- | --- |
| `AttemptIds` | `{a1, a2}` | Permite probar reserva inicial, fallo `FAILED_PRE_SEND` con *fallback*, expiración/reemplazo `SUPERSEDED`, y pagos divididos entre intentos sucesivos. |
| `TxIds` | `{t1, t2, t3}` | Permite cubrir pagos parciales múltiples (`1 + 1 = 2`), pago completo más duplicado, y pago legítimo seguido de sobrepago o pago tardío (`1 + 2 = 3`). |
| `Workers` | `{w1, w2}` | Modela dos procesos concurrentes compitiendo por `ApplyVerifiedPayment`, robo de *lease* en `ClaimShopifySync` y expiración/restock en `ExpireUnpaidOrder`. |
| `ExpectedAmount` | `2` | Monto esperado discreto (p. ej., equivalente a `MXN 200` / `20,000` centavos) con transacciones candidatas en `1..MaxTxAmount` (`MaxTxAmount = 3`, `MaxPaidAmount = 9`). |
| `OverpaymentTolerance` | `0` | Frontera exacta entre pago completo (`paidAmount = 2`) y sobrepago (`paidAmount > 2`), activando `OVERPAYMENT` ante cualquier exceso. |
| `MaxSyncAttempts` | `2` | Cota finita de reintentos en el ciclo `PENDING_SYNC -> SYNCING -> SYNC_FAILED -> SYNCING` para evitar lazos infinitos no terminales. |
| `MaxOrderVersion` | `15` | Cota superior para el contador monotónico `Order.version` bajo *optimistic locking*. |
| `NULL` | `NULL` | Valor modelo nulo para `activeAttempt` y `syncOwner`. |
| `SYMMETRY` | `Symmetry` | `Permutations(AttemptIds) \cup Permutations(TxIds) \cup Permutations(Workers)`, preservando las métricas contables mediante `SumLedger(TxIds)` determinista. |

---

## 4. Verificación de invariantes (`0` errores) y matices semánticos

Todos los invariantes declarados en [`ReconciliacionCodi.cfg`](ReconciliacionCodi.cfg) fueron verificados sobre los `377,178` estados distintos con **`0` violaciones** `[HECHO]`:

| Invariante | Estado TLC | Definición matemática y significado exacto en V3 | Matiz semántico verificado contra el código Python |
| --- | --- | --- | --- |
| **`TypeOK`** | `PASS` (`0` errores) | Cada variable de estado y registro en `attempts`, `ledger`, `workerSyncClaim` y `workerRestockClaim` permanece dentro de sus dominios finitos declarados. | Valida consistencia de tipos en todas las transiciones posibles, incluidos reintentos fallidos y robos de *lease*. |
| **`NoDoubleCredit`** | `PASS` (`0` errores) | `paidAmount = SumLedger(TxIds)`, cada entrada presente en `ledger[t]` tiene `amount > 0` y estado en `{"APPLIED", "IN_REVIEW"}`, y cuando `orderStatus /= "NEEDS_REVIEW"` toda entrada presente tiene `status = "APPLIED"`. | **Acumulación de `paid_amount_centavos`:** en `dynamo_repo.py:1094`, `new_paid = order.paid_amount_centavos + amount_centavos` suma tanto transacciones `APPLIED` como `IN_REVIEW` (p. ej., ante un `OVERPAYMENT` de `35000 + 35000 = 70000`). La unicidad de `PEY_TX#<tx_id>` (`attribute_not_exists(PK)`) garantiza que ningún `tx_id` se contabilice más de una vez por *webhooks* duplicados, *out-of-order* o barridos concurrentes. |
| **`SingleActiveAttempt`** | `PASS` (`0` errores) | `Cardinality(ActiveAttempts) <= 1` (donde los estados activos son `RESERVED`, `IN_FLIGHT`, `AWAITING_PAYMENT`, `OUTCOME_UNKNOWN`) y `ActiveAttempts /= {} => ActiveAttempts = {activeAttempt}`. | `reserve_attempt` ejecuta un `TransactWriteItems` con `ConditionCheck` sobre `ATTEMPT#<prev_id>` exigiendo estado terminal/reemplazable (`FAILED_PRE_SEND`, `EXPIRED`, `SUPERSEDED`, `PAID`); mientras un intento permanezca en `IN_FLIGHT` u `OUTCOME_UNKNOWN`, ninguna carrera puede crear un segundo intento activo. |
| **`MarkPaidOnlyWhenFullyPaid`** | `PASS` (`0` errores) | `~badMarkPaid`, `shopifyMarkedPaid => (paidAmount >= ExpectedAmount /\ orderStatus \in {"PAID", "NEEDS_REVIEW"})`, `syncStatus = "SYNCED" => shopifyMarkedPaid`, y nunca `shopifyMarkedPaid` ni `syncStatus \in {"PENDING_SYNC", "SYNCING", "SYNCED"}` en estados previos al pago (`PENDING_PAYMENT`, `CODI_ISSUED`, `PARTIALLY_PAID`, `CANCELLED`, `EXPIRED`). | **Sobrepago post-sync:** si la orden alcanza `PAID` y completa `SYNCED` (`shopifyMarkedPaid = TRUE`) legítimamente y *después* llega una segunda transacción (`OVERPAYMENT`), `orderStatus` pasa a `NEEDS_REVIEW` conservando `shopifyMarkedPaid = TRUE /\ syncStatus = "SYNCED"`. Por el contrario, si `NEEDS_REVIEW` se alcanzó antes de sincronizar, se cumple estrictamente `~shopifyMarkedPaid /\ syncStatus = "NOT_READY"`. |
| **`NoRestockAfterPayment`** | `PASS` (`0` errores) | `~badRestock`, `restockStatus = "PENDING_RESTOCK" => (orderStatus = "EXPIRED" /\ paidAmount = 0)`, y `restockStatus \in {"RESTOCKED", "RESTOCK_FAILED"} => orderStatus \in {"EXPIRED", "NEEDS_REVIEW"}`. | **Pago tardío post-restock:** si una orden expira con `paidAmount = 0`, ejecuta legítimamente `orderCancel(restock=True)` pasando a `RESTOCKED`, y *después* recibe un pago tardío (`LATE_PAYMENT_AFTER_EXPIRY`), la orden transiciona a `NEEDS_REVIEW` conservando `RESTOCKED`. Si el pago tardío llega mientras estaba en `PENDING_RESTOCK`, el endurecimiento M1 limpia `restockStatus = "NONE"` e impide invocar `orderCancel(restock=True)`. |
| **`ExceptionsIsolated`** | `PASS` (`0` errores) | Todo `ledger[t].status = "IN_REVIEW"` implica `orderStatus = "NEEDS_REVIEW"` y `syncStatus \notin {"PENDING_SYNC", "SYNCING"}`; además, en `NEEDS_REVIEW` se cumple `syncStatus /= "PENDING_SYNC"`, `~badMarkPaid`, `~badRestock` y `((shopifyMarkedPaid /\ syncStatus = "SYNCED") \/ (~shopifyMarkedPaid /\ syncStatus = "NOT_READY"))`. | Garantiza que sobrepagos, pagos tardíos, desajustes de cuenta bancaria (`BANK_ACCOUNT_MISMATCH`) o montos inválidos (`AMOUNT_MISMATCH`) queden aislados en `IN_REVIEW` + `NEEDS_REVIEW`, sin encolar `RECONCILE#SHOPIFY_SYNC` ni disparar `restock`. |

---

## 5. Auditoría código Python vs. especificación: 2 brechas TOCTOU endurecidas en M1

Durante el contraste entre la máquina concurrente TLA+ y la implementación V3 en `dynamo_repo.py` y `reconciliation_service.py`, se identificaron y corrigieron quirúrgicamente **2 ventanas TOCTOU (*time-of-check to time-of-use*) / guardas condicionales incompletas** `[HECHO]`:

### 5.1 Brecha 1: `SYNCING` vs. sobrepago concurrente (`MarkPaidOnlyWhenFullyPaid`)

- **Defecto detectado antes de M1:**
  1. En `reconciliation_service.py` (`sync_shopify_order_if_needed`), un *worker* adquiría el *lease* vía `claim_shopify_sync` (`shopify_sync_status -> SYNCING` mientras `order.status == PAID`) y posteriormente llamaba a `draft_order_complete` y `order_mark_as_paid` sin re-leer el estado consistente de la orden antes de cada mutación HTTP. Si entretanto un *webhook* o *poll* aplicaba un sobrepago vía `apply_verified_payment`, `order.status` ya había pasado a `NEEDS_REVIEW`, pero el *worker* continuaba hacia Shopify.
  2. En `dynamo_repo.py`, `complete_shopify_sync` y `fail_shopify_sync` dependían solo de `attribute_exists(PK) AND shopify_sync_status = :syncing` (y `expected_version` opcional) sin exigir explícitamente `#s = :paid` en la `ConditionExpression`.
  3. Al entrar a `NEEDS_REVIEW` con `not order.shopify_marked_paid`, `apply_verified_payment` removía `GSI2PK, GSI2SK`, pero podía dejar `shopify_sync_status` en `PENDING_SYNC`, `SYNCING` o `SYNC_FAILED` con un *lease* colgante.
- **Endurecimiento aplicado en M1 (`[HECHO]`):**
  - `src/shopify_codi/storage/dynamo_repo.py`:
    - En `complete_shopify_sync` (línea `1576`) y `fail_shopify_sync` (línea `1621`), se añadió `AND #s = :paid` a `ConditionExpression`.
    - En `apply_verified_payment` (líneas `1197–1205`), cuando `(review_reason is not None or order.status == OrderStatus.NEEDS_REVIEW) and not order.shopify_marked_paid`, se fuerza `shopify_sync_status = NOT_READY` y se remueven `GSI2PK`, `GSI2SK` y `shopify_sync_lease_until_epoch` (preservando intacto `shopify_marked_paid = True` / `SYNCED` en sobrepagos post-sync).
  - `src/shopify_codi/services/reconciliation_service.py`:
    - En `sync_shopify_order_if_needed`, se agregó re-lectura consistente (`self._repo.get_order(..., ConsistentRead=True)`) inmediatamente antes de `draft_order_complete` (líneas `698–706`) y antes de `order_mark_as_paid` (líneas `719–727`), abortando limpiamente si `fresh is None or fresh.status != OrderStatus.PAID or fresh.shopify_marked_paid or fresh.version != claimed.version or fresh.shopify_sync_status != ShopifySyncStatus.SYNCING`.

### 5.2 Brecha 2: `EXPIRED` / `PENDING_RESTOCK` vs. pago tardío concurrente (`NoRestockAfterPayment`)

- **Defecto detectado antes de M1:**
  1. En `reconciliation_service.py` (`_maybe_cancel_expired_unpaid_order`), tras ejecutar `mark_order_expired_if_unpaid` (`Order -> EXPIRED`, `shopify_restock_status -> PENDING_RESTOCK`), el *worker* invocaba `shopify_client.order_cancel(..., restock=True)` sin re-leer `get_order` antes de la llamada HTTP. Un pago tardío concurrente (`apply_verified_payment`) podía mover la orden a `NEEDS_REVIEW` con `paid_amount_centavos > 0` justo antes de la llamada a Shopify.
  2. En `dynamo_repo.py`, `complete_shopify_restock` y `fail_shopify_restock` verificaban `#s = :expired`, pero no `paid_amount_centavos = :zero`.
  3. Al recibir un pago tardío sobre una orden `EXPIRED` con `shopify_restock_status == "PENDING_RESTOCK"`, `apply_verified_payment` no limpiaba `PENDING_RESTOCK`.
- **Endurecimiento aplicado en M1 (`[HECHO]`):**
  - `src/shopify_codi/storage/dynamo_repo.py`:
    - En `complete_shopify_restock` (línea `1723`) y `fail_shopify_restock` (línea `1768`), se añadió `AND paid_amount_centavos = :zero` a `ConditionExpression`.
    - En `apply_verified_payment` (líneas `1206–1211`), cuando `order.status == OrderStatus.EXPIRED and order.shopify_restock_status == "PENDING_RESTOCK"`, se restablece `shopify_restock_status = "NONE"` (preservando `"RESTOCKED"` si el *restock* concluyó antes del pago tardío).
  - `src/shopify_codi/services/reconciliation_service.py`:
    - En `_maybe_cancel_expired_unpaid_order` (líneas `211–220`), se agregó re-lectura consistente (`self._repo.get_order(...)`) inmediatamente antes de `shopify_client.order_cancel(..., restock=True)`, abortando si `fresh is None or fresh.status != OrderStatus.EXPIRED or fresh.paid_amount_centavos != 0 or fresh.shopify_restock_status != "PENDING_RESTOCK"`.

### 5.3 Declaración honesta de alcance: frontera física HTTP vs. DynamoDB

No existe un protocolo de confirmación en dos fases (*2PC*) distribuido entre AWS DynamoDB y la API Admin GraphQL de Shopify sobre HTTPS. Aunque las lecturas consistentes (`ConsistentRead=True`) previas a `order_mark_as_paid` / `order_cancel` eliminan la ventana de carrera en memoria y las expresiones condicionales en DynamoDB impiden confirmar estados inválidos, subsiste inevitablemente una **ventana física residual sub-milisegundo** entre la recepción de `get_order` y el envío del `POST` HTTPS hacia Shopify. Si un pago concurrente se confirma en DynamoDB durante esos microsegundos en tránsito, el *commit* condicional posterior (`complete_shopify_sync` / `complete_shopify_restock`) fallará por `StateConflictError` (`ConditionalCheckFailedException`), dejando la orden en `NEEDS_REVIEW` para inspección operativa explícita.

---

## 6. Matriz de trazabilidad *clean-room* (`ReconciliacionCodi.tla` <-> `src/shopify_codi/`)

### 6.1 Variables de estado TLA+ y entidades de dominio/almacenamiento

| Variable / Estructura TLA+ | Archivo y entidad Python | Atributo(s) / clave DynamoDB exactos |
| --- | --- | --- |
| `orderStatus` | `src/shopify_codi/domain/models.py` (`Order`, `OrderStatus` lín. `19–26`, `234`) | `Order.status` en `PK=MERCHANT#<shop>#ORDER#<id>, SK=META` |
| `activeAttempt` | `src/shopify_codi/domain/models.py` (`Order` lín. `237`) | `Order.active_attempt_id` |
| `paidAmount` | `src/shopify_codi/domain/models.py` (`Order` lín. `233`) | `Order.paid_amount_centavos` (enteros en centavos; propinas validadas excluidas) |
| `orderVersion` | `src/shopify_codi/domain/models.py` (`Order` lín. `235`) | `Order.version` (*optimistic locking* `#v = :expected_v`) |
| `reviewReason` | `src/shopify_codi/domain/models.py` (`Order` lín. `253`) | `Order.review_reason` |
| `syncStatus`, `syncAttempts`, `syncOwner` | `src/shopify_codi/domain/models.py` (`Order`, `ShopifySyncStatus` lín. `47–52`, `239–241`) | `Order.shopify_sync_status`, `shopify_sync_attempts`, `shopify_sync_lease_until_epoch`, `GSI2PK="RECONCILE#SHOPIFY_SYNC"` (`dynamo_repo.py:115–120`) |
| `shopifyMarkedPaid` | `src/shopify_codi/domain/models.py` (`Order` lín. `242`) | `Order.shopify_marked_paid` |
| `restockStatus` | `src/shopify_codi/domain/models.py` (`Order` lín. `244–246`) | `Order.shopify_restock_status` |
| `attempts[a]` | `src/shopify_codi/domain/models.py` (`Attempt`, `AttemptStatus` lín. `29–37`, `275–318`) | `status`, `channel`, `is_multiple_payments`, `requested_amount_centavos`, `GSI2PK="RECONCILE#OPEN"` (`dynamo_repo.py:141–145`) en `SK=ATTEMPT#<id>` |
| `ledger[t]` | `src/shopify_codi/domain/models.py` (`PeyTransactionLedger`, `LedgerStatus` lín. `55–57`, `321–349`) | `PK=PEY_TX#<tx_id>, SK=LEDGER`, `ledger_status`, `amount_centavos` |

### 6.2 Acciones TLA+ y métodos Python verificados

| Acción TLA+ | Archivo y método(s) Python exactos | Mecanismo de guarda / concurrencia |
| --- | --- | --- |
| `Init` | `storage/dynamo_repo.py:create_order` (lín. `214–237`) | `PutItem` con `ConditionExpression="attribute_not_exists(PK)"`; colisión idempotente por monto y moneda. |
| `ReserveAttempt` | `storage/dynamo_repo.py:reserve_attempt` (lín. `446–556`); `services/checkout_service.py:issue_codi_attempt`, `_reserve_and_dispatch` (lín. `580–988`) | `TransactWriteItems`: `Put` de `ATTEMPT` + `Update` de `ORDER` (`#v` y `active_attempt_id`) + `ConditionCheck` sobre intento previo en `{FAILED_PRE_SEND, EXPIRED, SUPERSEDED, PAID}`. |
| `StartInFlight` | `storage/dynamo_repo.py:transition_attempt_to_in_flight` (lín. `558–589`) | `UpdateItem` condicional `#s = :reserved AND #v = :expected_v`. |
| `PeyAckAwaiting` | `storage/dynamo_repo.py:transition_attempt_to_awaiting_payment` (lín. `591–695`) | `UpdateItem` `#s = :in_flight AND #v = :expected_v`; si un *webhook* ya liquidó como `PAID`, re-lee y retorna `PAID`. |
| `PeyTimeoutUnknown` | `storage/dynamo_repo.py:transition_attempt_to_outcome_unknown` (lín. `697–744`); `checkout_service.py` (lín. `699–706, 1107–1131`) | `UpdateItem` `#s = :in_flight -> OUTCOME_UNKNOWN`; bloquea nuevos `ReserveAttempt` y conserva `GSI2PK="RECONCILE#OPEN"`. |
| `PeyFailPreSend` | `storage/dynamo_repo.py:transition_attempt_to_failed_pre_send` (lín. `746–785`); `checkout_service.py` (lín. `1075–1104`) | `UpdateItem` `#s = :in_flight -> FAILED_PRE_SEND`; remueve `GSI2` y habilita *fallback* inmediato a `QR`. |
| `SupersedeAttempt` | `storage/dynamo_repo.py:supersede_attempt` (lín. `828–863`); `checkout_service.py` (lín. `748–755`) | `UpdateItem` `#s IN (:reserved, :awaiting) AND #v = :expected_v -> SUPERSEDED`. |
| `ExpireAttempt` | `storage/dynamo_repo.py:expire_attempt` (lín. `787–826`); `services/reconciliation_service.py:_expire_or_reschedule_attempt` (lín. `808–830`) | `UpdateItem` `#s IN (:reserved, :in_flight, :awaiting, :unknown) AND #v = :expected_v -> EXPIRED`. |
| `CancelOrder` | `storage/dynamo_repo.py:cancel_order` (lín. `337–412`) | `UpdateItem` `#v = :expected_v AND #s IN (:pending, :issued, :partial) -> CANCELLED`; jamás altera `PAID`/`NEEDS_REVIEW`/`EXPIRED`. |
| `ApplyVerifiedPayment` | `pey/client.py:verify_transaction_against_attempt` (lín. `239–469`), `verify_payment_link_against_attempt` (lín. `472–593`); `storage/dynamo_repo.py:apply_verified_payment` (lín. `1041–1338`); `services/reconciliation_service.py:process_pey_webhook`, `_apply_verified_tx_poll`, `sweep_bulk_transactions` (lín. `344–613, 761–806, 1233–1371`) | `TransactWriteItems` atómico: `Put` `PEY_TX#<tx_id>` (`attribute_not_exists(PK)`) + `Update` `ORDER` (`#v = :expected_order_v`) + `Update` `ATTEMPT` (`#v = :expected_attempt_v`). Excluye propinas dentro de `max_tip_centavos`, clasifica excepciones a `IN_REVIEW` + `NEEDS_REVIEW` y limpia `SYNCING`/`PENDING_RESTOCK` conforme a M1. |
| `ClaimShopifySync` | `storage/dynamo_repo.py:claim_shopify_sync` (lín. `1512–1566`) | `UpdateItem` condicional `#v = :expected_v AND #s = :paid AND shopify_marked_paid = :false` con *lease* de `60 s` sobre `SYNCING`. |
| `InvokeShopifyMarkPaidOk` / `InvokeShopifyMarkPaidFail` / `CommitShopifySyncSuccess` / `CommitShopifySyncFail` | `services/reconciliation_service.py:sync_shopify_order_if_needed` (lín. `663–759`); `storage/dynamo_repo.py:complete_shopify_sync` (lín. `1568–1611`), `fail_shopify_sync` (lín. `1613–1657`) | Re-lectura `ConsistentRead` antes de `draft_order_complete` y `order_mark_as_paid`; actualización condicional `#s = :paid AND shopify_sync_status = :syncing AND #v = :expected_v`. |
| `ExpireUnpaidOrder` / `InvokeShopifyOrderCancel` / `CommitShopifyRestock` | `storage/dynamo_repo.py:mark_order_expired_if_unpaid` (lín. `1663–1712`), `complete_shopify_restock` (lín. `1714–1757`), `fail_shopify_restock` (lín. `1759–1802`); `services/reconciliation_service.py:_maybe_cancel_expired_unpaid_order` (lín. `180–246`) | Exige `paid_amount_centavos = 0` y `#s IN (:pending, :issued)` al expirar; re-lectura `ConsistentRead` previa a `order_cancel(..., restock=True)`; guarda `#s = :expired AND paid_amount_centavos = :zero` en commit/fail de *restock*. |

---

## 7. Artefactos relacionados

- Especificación formal TLA+: [`specs/formal/reconciliacion/ReconciliacionCodi.tla`](ReconciliacionCodi.tla)
- Configuración de modelo TLC: [`specs/formal/reconciliacion/ReconciliacionCodi.cfg`](ReconciliacionCodi.cfg)
- Diagrama de estados Mermaid (`stateDiagram-v2`): [`specs/formal/reconciliacion/chart.mmd`](chart.mmd)
