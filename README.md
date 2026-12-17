# Conector Shopify–Pey CoDi V3.1 (Bounty Hackatón México 2026)

Entregable autónomo **V3.1** (infraestructura *multitenant* V2, pase regulatorio **Banxico Circular 2/2025** y **CNBV MTU**, optimizaciones algorítmicas de alto ROI y motor determinista de sensibilidad económica) para el **Shopify Bounty del Hackatón México 2026** (`MXN 60,000` en efectivo más 12 meses gratuitos del plan MAX de Pey, sujeto a evaluación y reglas en `pey.build/prizes` y `hackatonmexico.com/reglas` §§15.2–15.11). Integra un conector *serverless* en AWS entre **Shopify Custom App (despliegue autoalojado por comercio)** y **Pey OpenAPI `v2026-10-20`**, endurecido tras la auditoría externa de falsación de 53 páginas ([`DR_FALSACION_SHOPIFY_CODI.pdf`](docs/deep_research/DR_FALSACION_SHOPIFY_CODI.pdf), 147 fuentes primarias), junto con el simulador sintético *Simula* (`arXiv:2603.29791`), el motor determinista `Decimal` de sensibilidad (`simula.sensitivity`), la comparativa V1 → V2 → V3 ([`docs/COMPARATIVA_ARQUITECTURA_Y_SENSIBILIDAD.md`](docs/COMPARATIVA_ARQUITECTURA_Y_SENSIBILIDAD.md)) y el esquema de telemetría de 8 bloques.

> **Aislamiento *clean-room* y postura de cumplimiento:** El 100% del código, IaC, extensión UI, pruebas y documentación reside exclusivamente dentro de este repositorio independiente (`shopify-pey-codi/`, desarrollado en aislamiento clean-room respecto a TAVI). No existen importaciones de `tavi.*` ni código copiado de TAVI o terceros para la lógica central. **No** se despliega a cuentas AWS reales, **no** se ejecutan pagos con dinero real, **no** se realizan llamadas de red a Shopify o Pey en vivo y **no** se incluyen secretos reales. Por las restricciones vigentes de Shopify (Cláusula 2.3.18 y Requisito App Store 1.1.2), V2 se delimita honestamente a **despliegue autoalojado por comercio** (sin distribución en la App Store ni acceso a Shopify Payments Partner); véase [`docs/CUMPLIMIENTO_SHOPIFY_Y_PEY.md`](docs/CUMPLIMIENTO_SHOPIFY_Y_PEY.md).

---

## Tabla de contenidos

- [1. Arquitectura AWS V2 (`infra/stack.py`) y evolución V1 -> V2 -> V3](#1-arquitectura-aws-v2-infrastackpy-y-evolución-v1---v2---v3)
- [2. Modelo single-table DynamoDB, KMS Envelope e idempotencia (`storage/`)](#2-modelo-single-table-dynamodb-kms-envelope-e-idempotencia-storage)
- [3. Adaptador Pey OpenAPI `v2026-10-20` y conciliación masiva (`pey/` y `services/`)](#3-adaptador-pey-openapi-v2026-10-20-y-conciliación-masiva-pey-y-services)
- [4. Ciclo Shopify `2026-10`, UI Extension y límites contractuales (`shopify/` y `extensions/`)](#4-ciclo-shopify-2026-10-ui-extension-y-límites-contractuales-shopify-y-extensions)
- [5. Seguridad algorítmica, elasticidad `d*` y benchmark Simula V3 (`optimizer/` y `simula/`)](#5-seguridad-algorítmica-elasticidad-d-y-benchmark-simula-v3-optimizer-y-simula)
- [6. Licencias verificadas de datasets y brechas `DESCONOCIDO`](#6-licencias-verificadas-de-datasets-y-brechas-desconocido)
- [7. Estructura del repositorio y verificación offline reproducible](#7-estructura-del-repositorio-y-verificación-offline-reproducible)

---

## 1. Arquitectura AWS V2 (`infra/stack.py`) y evolución V1 -> V2 -> V3

La pila **AWS CDK v2** (`ShopifyCodiStack` en [`infra/stack.py`](infra/stack.py) y [`infra/app.py`](infra/app.py)) conserva intactas las optimizaciones de costo y ciclo de vida derivadas de las Prioridades 2 y 4 del informe Deep Research, sobre las cuales V3.1 agrega tres optimizaciones algorítmicas sin modificar la infraestructura CDK:

| Etapa arquitectónica | Configuración clave | Factura AWS (`100` ord × `50` tiendas) | TCO Total (`100` ord × `50` tiendas) |
| --- | --- | ---: | ---: |
| **V1 Baseline (`[ANTECEDENTE]`)** | API Gateway REST (`USD 3.50/M`), Lambda Py3.11 x86, `4` Secrets Manager/tienda (`USD 1.60/mes`), cron `rate(1 minute)` (`43,200` ejecuciones vacías/mes) | `MXN 34.02/tienda/mes` | `MXN 1,778.02/tienda/mes` |
| **V2 Multitenant (`[HECHO]`)** | HTTP API v2 (`USD 1.00/M`), Lambda Py3.13 `arm64`, `1` KMS CMK + sobre AES-GCM DynamoDB + caché `300 s`, Scheduler `at(...)` (`0` ociosas) | **`MXN 0.63/tienda/mes`** (`-98.15%`) | `MXN 168.63/tienda/mes` |
| **V3.1 Algorítmica (`[HECHO]`)** | Misma pila CDK V2 + Opt 1 (`d*`-aware 3 brazos y breaker `12%/25`), Opt 2 (coalescencia `<= 80/pág.` y sondeo `10 s`/`60 s`), Opt 3 (TTL adaptativo de inventario) | **`MXN 0.63/tienda/mes`** (`-98.15%`) | **`MXN 158.63/tienda/mes`** (`-MXN 10.00/tienda` vs V2) |

Para el desglose completo de las `25` celdas de TCO, la matriz de `140` celdas de `d*`, las `16` celdas de ráfaga *flash-sale* y el estrés de falla `PN`, véase [`docs/COMPARATIVA_ARQUITECTURA_Y_SENSIBILIDAD.md`](docs/COMPARATIVA_ARQUITECTURA_Y_SENSIBILIDAD.md).

| Componente AWS | Configuración V1 -> V2 | Impacto cuantificado en costo y operación |
| --- | --- | --- |
| **AWS Lambda** | `Python 3.11` (x86) -> **`Python 3.13` en `arm64` (Graviton2)** (`256 MB`, 4 funciones) | Elimina el riesgo de deprecación de Python 3.11 (30 jun. 2027; soporte AL2023 hasta jun. 2029) y recorta `-20%` el costo por GB-s (`USD 0.0000133334` vs `USD 0.0000166667`). |
| **Amazon API Gateway** | REST API (`USD 3.50/M`) -> **HTTP API v2 `ShopifyCodiHttpApi`** (`USD 1.00/M`, Payload `2.0`, CORS habilitado) | `-71%` en tarifa por millón de peticiones; CORS permite consumo directo desde la UI Extension de Shopify y `HttpIamAuthorizer` protege `POST /reconcile/run`. |
| **Gestión de Secretos** | 4 secretos por tienda en Secrets Manager (`USD 1.60/mes`) -> **1 sola llave `AWS KMS CMK`** (`enable_key_rotation=True`, `RemovalPolicy.RETAIN`) + credenciales cifradas en DynamoDB + caché en memoria `300 s` | Suprime el piso fijo que absorbía `94.8%` de la factura AWS a bajo volumen: en despliegue multitenant optimizado (50 tiendas), el costo AWS a 100 órdenes/mes baja de `MXN 34.03/tienda/mes` a **`MXN 0.63/tienda/mes`** (`~98%` de reducción; `MXN 1.25/tienda/mes` a 1,000 órdenes/mes). |
| **Programación de Conciliación** | Regla `EventBridge rate(1 minute)` (`43,200` ejecuciones vacías/mes) -> **EventBridge Scheduler bajo demanda** (`ScheduleGroup` `ShopifyCodiReconcileGroup` + `SchedulerInvokeRole` + `ActionAfterCompletion="DELETE"`) | **0** invocaciones ociosas cuando no hay intentos abiertos (`14 M/mes` gratuitas en Scheduler). Las Lambdas reciben únicamente `scheduler:CreateSchedule`, `DeleteSchedule`, `GetSchedule` sobre el grupo e `iam:PassRole` acotado a `scheduler.amazonaws.com`. |
| **Amazon DynamoDB** | Tabla única `ShopifyCodiTable` (`PAY_PER_REQUEST`, PITR habilitado, TTL `ttl_epoch`, `RemovalPolicy.RETAIN`, `GSI1`, `GSI2`) | Almacena órdenes, intentos, libro mayor `PEY_TX`, inbox de webhooks y configuraciones cifradas multitenant `MERCHANT#<shop>#CONFIG` con mínimo privilegio IAM (`kms:Decrypt` sin secretos en texto plano en variables de entorno). |

### Rutas HTTP API v2 (`ShopifyCodiHttpApi`)

| Ruta HTTP API v2 | Handler Lambda | Autorización / Protección |
| --- | --- | --- |
| `POST /webhooks/shopify/orders-create`<br>`POST /webhooks/shopify/orders-cancelled`<br>`POST /webhooks/shopify/draft-orders-create` | `shopify_codi.handlers.api_handlers.orders_create_handler` | Firma HMAC-SHA256 sobre bytes crudos por `X-Shopify-Shop-Domain` (`HTTP 401` si falta tenant o firma). |
| `GET /checkout/session/{order_token}`<br>`GET /checkout/session/by-order/{shopify_order_id}`<br>`POST /checkout/session/{order_token}/issue`<br>`GET /checkout/session/{order_token}/status` | `shopify_codi.handlers.api_handlers.checkout_session_handler` | Token opaco de sesión (o lookup `by-order` con `shop_domain` + CORS para extensión UI); cero teléfonos en respuestas. |
| `POST /webhooks/pey`<br>`POST /webhooks/pey/{shop_domain}` | `shopify_codi.handlers.api_handlers.pey_webhook_handler` | `Standard Webhooks` (`webhook-id`, `webhook-timestamp`, `webhook-signature`, tolerancia `300 s`) resuelto por ruta, `externalMetadata` o `GSI1` antes de verificar firma. |
| `POST /reconcile/run` | `shopify_codi.handlers.api_handlers.reconcile_worker_handler` | **`AWS_IAM` (`HttpIamAuthorizer`)**; soporta modos `attempt_reconcile` (tick de Scheduler), `bulk_sweep` (`80/página`) y barrido `open_attempts`. |

---

## 2. Modelo single-table DynamoDB, KMS Envelope e idempotencia (`storage/`)

Toda la aritmética monetaria interna usa **enteros en centavos** (`int > 0`, `1 MXN = 100 centavos`), convirtiendo a pesos decimales únicamente en la frontera HTTP de Pey. El repositorio [`dynamo_repo.py`](src/shopify_codi/storage/dynamo_repo.py) y el proveedor de sobre [`kms_envelope.py`](src/shopify_codi/storage/kms_envelope.py) gobiernan cinco tipos de registro en `ShopifyCodiTable`:

| Entidad | `PK` | `SK` | `GSI1` | `GSI2` | Invariantes clave |
| --- | --- | --- | --- | --- | --- |
| **Order** | `MERCHANT#<shop>#ORDER#<order_id>` | `META` | `ORDER_TOKEN#<token>` / `META` | `RECONCILE#SHOPIFY_SYNC` / `<epoch_12d>#<shop>#<order_id>` *(solo cuando `status == "PAID"` y falta sincronizar)* | Versionado optimista (`version`), `expected_amount_centavos`, `paid_amount_centavos`, `shopify_restock_status`, `receipt_notified`, *lease* de sincronización (`60 s`). |
| **Attempt** | `MERCHANT#<shop>#ORDER#<order_id>` | `ATTEMPT#<attempt_id>` | `PEY_PAYMENT_LINK#<id>`, `PEY_PAYABLE#<id>` o `PEY_TX#<tx_id>` | `RECONCILE#OPEN` / `<epoch_12d>#<attempt_id>` *(solo mientras está abierto)* | Estados `RESERVED -> IN_FLIGHT -> AWAITING_PAYMENT \| OUTCOME_UNKNOWN \| PAID \| FAILED_PRE_SEND \| EXPIRED \| SUPERSEDED`; almacena `reconcile_schedule_name`, `is_multiple_payments`, `has_tip`, `fallback_rail`. |
| **Pey Tx Ledger** | `PEY_TX#<transaction_id>` | `LEDGER` | — | — | Unicidad global por `transaction_id` vía `ConditionExpression="attribute_not_exists(PK)"`. |
| **Webhook Inbox** | `WEBHOOK#<provider>#<delivery_id>` | `INBOX` | — | — | Deduplicación con *lease* (`30 s`), detección de colisión `payload_sha256` (`HTTP 409`) y TTL automático (`ttl_epoch`). |
| **Merchant Config** | `MERCHANT#<shop>#CONFIG` | `SECRETS` | — | — | Cifrado de sobre **AES-256-GCM** con DEK generada por `kms:GenerateDataKey`, nonce de 12 bytes, `AAD = <shop_domain>:v<config_version>`, sin persistir la DEK en claro; caché en memoria `300 s` (`get_merchant_secrets_cached`). |

> **Verificación formal TLA+/TLC (`[HECHO]`):** La máquina de estados concurrente de `Order`, `Attempt`, `PEY_TX#`, *outbox* `RECONCILE#SHOPIFY_SYNC` y *restock* TTL fue verificada exhaustivamente en TLA+/TLC (`6,964,613` estados generados, `377,178` estados distintos, profundidad `14`, `0` errores en `TypeOK` y los 5 invariantes `NoDoubleCredit`, `SingleActiveAttempt`, `MarkPaidOnlyWhenFullyPaid`, `NoRestockAfterPayment`, `ExceptionsIsolated`). Véanse [`specs/formal/reconciliacion/report.md`](specs/formal/reconciliacion/report.md) y el diagrama [`specs/formal/reconciliacion/chart.mmd`](specs/formal/reconciliacion/chart.mmd).

---

## 3. Adaptador Pey OpenAPI `v2026-10-20` y conciliación masiva (`pey/` y `services/`)

El cliente [`src/shopify_codi/pey/client.py`](src/shopify_codi/pey/client.py), el verificador [`src/shopify_codi/pey/webhooks.py`](src/shopify_codi/pey/webhooks.py) y [`reconciliation_service.py`](src/shopify_codi/services/reconciliation_service.py) implementan el contrato completo de **Pey OpenAPI `v2026-10-20`**:

1. **CoDi QR y CoDi Push (`POST /codi/qr` y `POST /codi/pn`):**
   - Concepto saneado (`<= 40` caracteres), expiración mínima `>= 360 s` en `PN`, `phoneNumber` de 10 dígitos mexicanos estrictamente efímero en memoria (nunca persistido en DynamoDB, logs ni telemetría).
   - Ante error `4xx` previo al envío (`FAILED_PRE_SEND`), respalda inmediatamente a `QR`; ante *timeout* (`408`/`5xx`), transiciona a `OUTCOME_UNKNOWN` y delega recuperación a EventBridge Scheduler.
2. **Pey Hosted Payment Links (`POST /payment-link/create`, `POST /payment-link/update`, `GET /payment-link/{id}`):**
   - Soporta `isMultiplePayments` (`PENDING -> PARTIAL -> PAID | EXPIRED | CANCELLED`) y propinas desglosadas (`hasTip` con tope `MAX_TIP_CENTAVOS`): si `tip_amount_centavos <= max_tip_centavos`, la propina se excluye del principal de la orden para conservar intacto el invariante contable de `Order.paid_amount_centavos`; excesos no desglosados o por encima del tope pasan a `IN_REVIEW` (`OVERPAYMENT`).
   - Procesa eventos `payment_link.status_updated` verificando siempre contra `GET /payment-link/{id}` y aplicando idempotencia por transacción individual.
3. **Barrido Masivo de Transacciones (`GET /transaction/bank-account/{id}` y `GET /transaction/api-key`):**
   - Paginación por cursor `nextToken` (`1 <= limit <= 80` pagos por página) invocada vía `sweep_bulk_transactions` (`mode="bulk_sweep"` en `POST /reconcile/run`), aislando fallos por transacción para evitar *poison pills* en lotes de hasta `800` registros por corrida.

---

## 4. Ciclo Shopify `2026-10`, UI Extension y límites contractuales (`shopify/` y `extensions/`)

- **API `2026-10` y limpieza de deprecaciones (`graphql_client.py`):** Fija `SHOPIFY_API_VERSION="2026-10"` y elimina el parámetro deprecado `draftOrderComplete.paymentPending` de `_DRAFT_ORDER_COMPLETE_MUTATION`.
- **Liberación automática de inventario (`orderCancel(restock: true)`):** Cuando expira un intento de cobro en una orden impaga (`paid_amount_centavos == 0`, estado `PENDING_PAYMENT` o `CODI_ISSUED`) y `AUTO_CANCEL_EXPIRED_ORDERS=true`, `ReconciliationService` marca la orden `EXPIRED` de forma condicional y llama a `orderCancel(reason: DECLINED, restock: true)` para liberar inventario `Committed`. Jamás cancela órdenes `PARTIALLY_PAID`, `PAID` o `NEEDS_REVIEW`.
- **Hook de recibo transaccional post-`orderMarkAsPaid` (`receipt_notifier.py`):** Debido a que Shopify no envía automáticamente un segundo correo tras `orderMarkAsPaid`, `ReceiptNotifierProtocol` (`HttpWebhookReceiptNotifier`) emite un evento firmado `TransactionalReceiptEvent` (sin teléfonos en claro) en modo *best-effort* no bloqueante.
- **UI Extension nativa (`extensions/codi-thank-you/`):** Sustituye a los `ScriptTags` (desactivados el 26 de agosto de 2026 en Basic/Grow/Advanced) mediante `purchase.thank-you.block.render` y `customer-account.order-status.block.render` (`api_version = "2026-04"`, `network_access = true`), renderizando el QR con `<s-qr-code>`, enlace manual/CLABE SPEI y solicitud opcional de CoDi Push. Distingue dos avisos separados: bloqueo por tope duro **Banxico Circular 2/2025** (`6,000 UDIs` ≈ `MXN 52,000.00`) y banner informativo no bloqueante **CNBV MTU** (`1,500 UDIs` ≈ `MXN 12,800.00`; mención a tope mensual de `750 UDIs` en cuentas Nivel 1) con botón secundario a `PAYMENT_LINK` o caja `spei_advisory` sin ocultar `<s-qr-code>` ni los botones `QR`/`PN`. Peso total del paquete de **`14,405` bytes** (`~14.1 KB`, con `13,610` bytes en `ThankYouCodi.jsx`, muy debajo del límite de `64 KB` / `65,536` bytes), **cero `ScriptTags`** y **cero auto-redirección**.
- **Límites documentados (`docs/CUMPLIMIENTO_SHOPIFY_Y_PEY.md`):** Detalla la Cláusula 2.3.18 y Requisito App Store 1.1.2 (por qué V2 es autoalojado por tienda), la ausencia de mutación `markAsRefunded` offline en Shopify frente a pagos CoDi irreversibles y los riesgos de los términos de Koshi/Pey (sin sandbox, 5 días de alta Banxico, 90 días de inactividad, Cláusulas 3.8 y 4.3, tarifas Anexo B `[DESCONOCIDO]`).

---

## 5. Seguridad algorítmica, elasticidad `d*` y benchmark Simula V3 (`optimizer/` y `simula/`)

### Optimizaciones algorítmicas V3.1 de alto ROI y controles regulatorios

1. **Nivel 1 — Tope duro regulatorio Banxico Circular 2/2025 (`BANXICO_CODI_REGULATORY_CAP_CENTAVOS = 5_200_000`):** **`[HECHO]`** La **Circular 2/2025** de Banco de México (DOF 21 feb. 2025, reforma a la Circular 14/2017) elevó el tope obligatorio para generar y recibir Mensajes de Cobro CoDi de `1,500 UDIs` (histórico `MXN 8,000.00`) a **`6,000 UDIs`** (`~MXN 52,000–53,900` a dic. 2026; parámetro configurable `CODI_CAP_CENTAVOS = 5200000` centavos = `MXN 52,000.00`, conservando `BANXICO_CODI_BASE_CAP_CENTAVOS` como alias retrocompatible). *Fe de erratas sobre la auditoría DR:* [`DR_FALSACION_SHOPIFY_CODI.pdf`](docs/deep_research/DR_FALSACION_SHOPIFY_CODI.pdf) citó el texto previo a 2025 de Circular 14/2017 (`MXN 8,000`); el conector V3 corrige el tope duro a `5_200_000` centavos (`6,000 UDIs`) para que pedidos válidos como `MXN 10,000.00` (`1_000_000` centavos) procedan normalmente (`HTTP 201`) y nunca sean rechazados erróneamente con `HTTP 422`. Solo por encima de `codi_cap_centavos` se activa `exceeds_codi_cap = True` con degradación automática hacia `PAYMENT_LINK` (`POST /payment-link/create`) o `SPEI_CLABE` (`reason="banxico_codi_cap_circular_2_2025_fallback"`), devolviendo `HTTP 422` en intentos explícitos de `QR`/`PN` salvo `ALLOW_ABOVE_CODI_CAP_OVERRIDE=true`.
2. **Nivel 2 — Aviso suave no bloqueante CNBV MTU (`CNBV_MTU_ADVISORY_CENTAVOS = 1_280_000`):** **`[HECHO]`** El **Monto Transaccional del Usuario (MTU)** por omisión fijado por la CNBV (vigente desde el 1 oct. 2025) es de **`1,500 UDIs`** (`~MXN 12,800–13,300`; umbral configurable `MTU_ADVISORY_CENTAVOS = 1280000` centavos = `MXN 12,800.00`, `0` desactiva el aviso), junto con el tope mensual de **`750 UDIs` (`~MXN 6,656`)** en cuentas digitales Nivel 1. En la banda `mtu_advisory_centavos < monto <= codi_cap_centavos`, el conector marca `exceeds_mtu_advisory = True` y `advisory_fallback_rail` (`PAYMENT_LINK` o `SPEI_CLABE` / `spei_advisory`) de forma **estrictamente no bloqueante**: jamás impide emitir CoDi `QR`/`PN`, jamás fija `fallback_rail` y jamás devuelve `HTTP 422`.
3. **Opt 1 — Bandit de 3 brazos consciente de riesgo y `d*` + breaker de dos niveles (`ContextualChannelBandit`):**
   - Extiende el enrutamiento a `("QR", "PN", "PAYMENT_LINK")` cuando `ENABLE_3ARM_ROUTING=true` (`enable_payment_link_arm=True`, conservando el modo de 2 brazos por defecto). Calcula `d*` contextual en tiempo real (`compute_context_d_star`), modula la exploración (`effective_kappa`) cuando `d* < 2.0%` o `ticket >= MXN 2,000.00`, suprime exploración ciega cuando `d* < 0.5%` tras señal empírica en cubetas padre (*Empirical Bayes pooling*) y ejecuta `observation_mode` determinista sobre `QR` con `shadow_channel`.
   - Opera un cortacircuitos `PN` de dos niveles: global (**`> 25%`** sobre ventana de **`50`** intentos, mínimo `25`) y endurecido para ticket alto / `d*` estrecho (**`> 12%`** sobre ventana de **`25`** intentos, mínimo `10`).
4. **Opt 2 — Coalescencia masiva y sondeo adaptativo (`HazardAwarePollScheduler` + `ReconciliationService`):**
   - `plan_coalesced_batches` agrupa intentos abiertos `QR`/`PN` por `(shop_domain, bank_account_id)` dentro de `coalesce_window_seconds=15` (`coalesce_min_batch_size=2`) solo cuando al menos un intento ya está vencido (preservando `SubGrace0% = 100.00%`), realizando barridos paginados `GET /transaction/bank-account/{id}` (o `/transaction/api-key` filtrado por `shop_domain`, hasta `80` por página) con respaldo seguro a `GET` individual ante `HTTP 404` o truncamiento.
   - Mantiene la ventana de gracia inicial (`22 s` para `QR`/`PAYMENT_LINK`, `18 s` para `PN`) y acelera el sondeo en tickets `>= MXN 2,000.00` a **`10 s`** en pico activo (`<= 90 s`) y **`60 s`** en cola tardía (`> 300 s`).
5. **Opt 3 — TTL adaptativo de retención de inventario (`compute_adaptive_hold_ttl_seconds`):**
   - Asigna expiración diferenciada antes de `orderCancel(reason: DECLINED, restock: true)`: **`300 s`** en `mobile_inapp_webview`, **`540 s`** en `mobile_browser`, **`900 s`** en `desktop_browser` y `PAYMENT_LINK`, y **`>= 360 s`** en `PN` (piso Pey OpenAPI).

### Resultados reproducibles del benchmark V3.1 (`--seed 20261214 --discovery-n 120 --holdout-n 60`)

- **Doble Crítico Simula (`StructuralCritic` + `SemanticRealismCritic`):** En `discovery` evaluó `131` candidatos, aceptó `120` y rechazó `11` por reglas semánticas (`0` estructurales). En `holdout` evaluó `65` candidatos, aceptó `60` y rechazó `5` por reglas semánticas (`0` estructurales), con verticales estrictamente disjuntas.
- **Comparativa en `holdout` congelado (60 escenarios):**

| Política | `Comp%` | `WebViewQR%` | `MobPN%` | `PNFail%` | `FbackRec%` | `DropP50` | `DropP95` | `AvgPoll` | `SubGrace0%` | `Safety` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `AlwaysQR+Fixed60s` | `75.00%` | `68.75%` | `N/A` | `0.00%` | `100.00%` | `29.0s` | `50.0s` | `2.373` | `100.00%` | `100%` |
| `StaticMobilePN+Fixed30s` | `80.77%` | `71.43%` | `90.00%` | `5.00%` | `100.00%` | `20.5s` | `26.6s` | `3.898` | `100.00%` | `100%` |
| `AdaptiveCodiPolicy` | **`80.77%`** | `71.43%` | `100.00%` | `10.00%` | `100.00%` | **`7.5s`** | **`12.0s`** | **`3.034`** | `100.00%` | `100%` |

- **Opt 3 — Liberación de inventario (`evaluate_inventory_hold_optimization`, `n=60`: `27` abandonos + `33` pagadores *heavy-tail*):**
  - SKU-minutos retenidos en abandonos: `405.00 min` (fijo `900 s`) -> `211.00 min` (adaptativo V3) = **`194.00 min` liberados (`47.90%`)**, con **`0/33` (`0.00%`)** cancelaciones prematuras y **`27/27`** órdenes reabastecidas vía `orderCancel(restock: true)`.
- **Guarda de tope duro `> MXN 52,000` / `6,000 UDIs` (`evaluate_high_cap_guard`, `n=12`, tickets `MXN 52,765.00` – `MXN 70,679.00`):**
  - `AdaptiveCodiPolicy`: **`0/12`** intentos CoDi sin guarda y **`12/12` (`100.00%`)** enrutados a riel de respaldo.
  - `AlwaysQR+Fixed60s` y `StaticMobilePN+Fixed30s`: `12/12` intentos CoDi sin guarda (`0/12`, `0.00%` respaldo).
- **Guarda de aviso no bloqueante CNBV MTU `> MXN 12,800` / `1,500 UDIs` (`evaluate_mtu_advisory_guard`, `n=12`, tickets `MXN 15,910.90` – `MXN 48,201.00`):**
  - Caso de control `MXN 10,000.00` (`1_000_000` centavos): `mxn_10k_valid_codi = True` (enruta a `QR`/`PN` con `exceeds_codi_cap=False` y `exceeds_mtu_advisory=False`).
  - Banda MTU (`MXN 12,801`–`52,000`): **`12/12`** permitidos en CoDi (`codi_allowed_count=12`), **`12/12`** señalizados con `exceeds_mtu_advisory=True` y `advisory_fallback_rail` poblado, y **`0/12`** falsos positivos de tope duro (`hard_cap_false_positive_count=0`, `mtu_advisory_non_blocking_verified=True`).
- **Telemetría de 8 bloques (`aggregate_pilot_telemetry`, `AdaptiveCodiPolicy` holdout `n=60`):**
  - `webhook_reliability_rate = 77.55%`, `poll_recovery_count = 11`, `cap_exceedance_count = 0`, `mtu_advisory_count = 0`
  - Latencia por canal: `PN` (`settled_n=12`, `P50=8.5s`, `P75=11.2s`, `P90=12.9s`, `P95=13.0s`), `QR` (`settled_n=37`, `P50=13.0s`, `P75=29.0s`, `P90=34.4s`, `P95=37.8s`).
- **Motor de sensibilidad `Decimal` (`simula.sensitivity`, `--seed 20261214 --format table`):**
  - **Superficie 1 (TCO):** En despliegue compartido (`50` tiendas × `100` órdenes/mes), la factura AWS baja `-98.15%` (`MXN 34.02` -> `MXN 0.63/tienda/mes`); en `1` tienda aislada la factura AWS baja `-17.8%`, donde V1 mantiene menor TCO total bajo `<= 1,000` órdenes/mes por amortización de plataforma, y V3 domina desde `>= 10` tiendas (o `>= 5,000` órdenes/mes) ahorrando `MXN 10.00` a `MXN 1,000.13/tienda/mes` vs V2 según volumen bajo tasas de excepción modeladas.
  - **Superficie 2 (`d*`, `5` tickets × `4` márgenes × `7` PSPs):** Frente a Conekta SPEI Promo (`MXN 8.12`, `M=0.40`), `d*` cae de `4.82%` (`MXN 350`) a `1.89%` (`MXN 886`), `0.67%` (`MXN 2,500`), **`0.17%`** (`MXN 10,000`) y **`0.07%`** (`MXN 25,000`), justificando la modulación `effective_kappa` en V3.
  - **Superficie 3 (Ráfagas `moto`):** Reducción de hasta **`72.48%`** de llamadas `GET` (`Burst=50`, `Drop%=25%`) y **`422`** llamadas ahorradas (`71.40%` en `Burst=200`, `Drop%=25%`) con `0` créditos dobles en `16/16` celdas.
  - **Superficie 4 (Estrés de falla `PN`):** El breaker de dos niveles preserva hasta **`+MXN 35,536.32`** vs `StaticMobilePN` al `60%` de falla (`+MXN 11,647.68` vs `AlwaysQR`), con sensibilidad conservadora explícita al `15%` (`-MXN 3,418.56` vs `StaticMobilePN`, aún `+MXN 29,631.52` sobre `AlwaysQR`). Véase [`docs/COMPARATIVA_ARQUITECTURA_Y_SENSIBILIDAD.md`](docs/COMPARATIVA_ARQUITECTURA_Y_SENSIBILIDAD.md).
- **Elasticidad de punto de equilibrio `d*` (`compute_break_even_conversion_drop`, margen bruto `M = 0.40`, `Costo_Var_CoDi = MXN 1.44`):**

```text
d* = (Comision_PSP - Costo_Var_CoDi) / (Ticket * M - Costo_Var_CoDi)
```

| Ticket de referencia (`M = 0.40`) | Shopify Payments Basic (`3.5% + MXN 3.00`) | Conekta SPEI Promo Directo (`MXN 8.12`) | Conekta SPEI Promo + `2%` Basic | Openpay SPEI (`MXN 9.28`) |
| --- | ---: | ---: | ---: | ---: |
| `MXN 350.00` (`low_350`) | `d* = 9.97%` | `d* = 4.82%` | `d* = 9.87%` | `d* = 5.66%` |
| `MXN 886.00` (`banxico_mean_886`) | `d* = 9.23%` | `d* = 1.89%` | `d* = 6.91%` | `d* = 2.22%` |
| `MXN 2,500.00` (`high_2500`) | `d* = 8.92%` | `d* = 0.67%` | `d* = 5.68%` | `d* = 0.79%` |
| `MXN 2,907.07` (`holdout_mean`) | `d* = 8.90%` | `d* = 0.58%` | `d* = 5.58%` | `d* = 0.68%` |

- **Metas de especificación (`spec_targets_met` = 12/12 `PASS`):** `completion_lift_vs_always_qr_ge_4pp` (`+5.77 pp`), `completion_ge_static_mobile_pn` (`+0.00 pp`), `dropped_webhook_p95_le_25s` (`12.0s`, `-38.00s` vs `AlwaysQR`), `avg_polls_strictly_lt_static_30s` (`3.034` vs `3.898`, `+0.8644` sondeos/orden ahorrados), `zero_double_credits`, `zero_false_mark_paid`, `invariant_pass_100pct`, `banxico_cap_enforced`, `mtu_advisory_non_blocking_verified`, `circuit_breaker_verified`, `pilot_telemetry_valid` e `inventory_hold_roi_verified`.

> **Nota epistemológica:** Los números de completado (`80.77%` vs `75.00%`) miden el comportamiento del conector real sobre el simulador offline (`moto` + `httpx.MockTransport`) bajo los `[SUPUESTO]` de `Simula` y **no** constituyen conversión medida en comercios reales. En contraste, las cotas `d*` muestran que frente a SPEI directo (`MXN 8.12`), basta una caída de conversión de `0.58%`–`1.89%` para neutralizar el ahorro en comisiones.

---

## 6. Licencias verificadas de datasets y brechas `DESCONOCIDO`

El detalle completo de licencias, sesgos y campos del piloto de 8 bloques reside en [`docs/DATASET_CANDIDATOS.md`](docs/DATASET_CANDIDATOS.md):

- **Olist (Brazilian E-Commerce Public Dataset):** `CC BY-NC-SA 4.0` (restricción No Comercial en Kaggle), `99,441` órdenes (`96,478` entregadas), 2016–2018, `BRL` (`[ANTECEDENTE]`).
- **UCI Online Retail & Online Retail II:** `CC BY 4.0` (DOI `10.24432/C5BW33`), `541,909` líneas (`1,067,371` en v2), 2010–2011, `GBP` (`[ANTECEDENTE]`).
- **REES46 eCommerce Behavior Data:** Uso gratuito con atribución a REES46 / Open CDP (`CDLA-Permissive-1.0` en dataset hermano de mensajería), `285 M` eventos (`view`, `cart`, `remove_from_cart`, `purchase`), oct. 2019 – abr. 2020 (`[ANTECEDENTE]`).
- **INEGI (ENDUTIH 2025, ENIF 2024, VABCOEL 2024):** *Términos de Libre Uso del INEGI* (`[HECHO]`).
- **Banxico SIE (`CF882`, `CF949`) e Informe Anual Infraestructuras 2025:** Datos públicos oficiales de Banco de México con citación (`[HECHO]`).
- **Dataset público mexicano de e-commerce con CoDi:** Declarado explícitamente **`[DESCONOCIDO]`** (inexistente a diciembre de 2026).

---

## 7. Estructura del repositorio y verificación offline reproducible

```text
shopify-pey-codi/
├── README.md
├── PROCEDENCIA.md
├── pyproject.toml
├── docs/
│   ├── COMPARATIVA_ARQUITECTURA_Y_SENSIBILIDAD.md
│   ├── CUMPLIMIENTO_SHOPIFY_Y_PEY.md
│   ├── DATASET_CANDIDATOS.md
│   └── deep_research/
│       ├── CONTEXT_PACKET_SHOPIFY_CODI.md
│       ├── DR_FALSACION_SHOPIFY_CODI.pdf
│       └── PROMPT_NEON_ALTO_SHOPIFY_MX.md
├── extensions/codi-thank-you/
│   ├── package.json
│   ├── shopify.extension.toml
│   └── src/ThankYouCodi.jsx
├── infra/
│   ├── app.py
│   └── stack.py
├── specs/formal/reconciliacion/
│   ├── ReconciliacionCodi.tla
│   ├── ReconciliacionCodi.cfg
│   ├── chart.mmd
│   └── report.md
├── src/shopify_codi/
│   ├── config.py
│   ├── domain/        (models.py, exceptions.py, policy_interface.py, telemetry.py)
│   ├── storage/       (dynamo_repo.py, kms_envelope.py)
│   ├── shopify/       (webhooks.py, graphql_client.py)
│   ├── pey/           (client.py, webhooks.py)
│   ├── services/      (checkout_service.py, reconciliation_service.py, scheduler_client.py, receipt_notifier.py)
│   ├── handlers/      (api_handlers.py)
│   ├── optimizer/     (channel_bandit.py, poll_scheduler.py, policy.py)
│   └── simula/        (taxonomy.py, generator.py, simulator.py, benchmark.py, sensitivity.py)
└── tests/
    ├── conftest.py
    ├── test_clean_room_isolation.py
    ├── test_dynamo_idempotency.py
    ├── test_gate2_regressions.py
    ├── test_infra_cdk.py
    ├── test_kms_and_scheduler.py
    ├── test_pey_reconciliation.py
    ├── test_properties_hypothesis.py
    ├── test_shopify_integration.py
    ├── test_simula_and_optimizer.py
    └── test_thank_you_extension.py
```

### Comandos de verificación offline

Ejecutar desde la raíz del repositorio clonado (`shopify-pey-codi/`) *(nota: el entorno local `.venv` corre sobre Python 3.11 conforme a `pyproject.toml`, mientras que `infra/stack.py` sintetiza offline las funciones Lambda CDK con `Runtime.PYTHON_3_13` y `Architecture.ARM_64`)*:

```bash
# 1. Crear entorno local Python 3.11 e instalar dependencias
uv venv --python 3.11 .venv
uv sync

# 2. Análisis estático (ruff)
uv run ruff check src infra tests

# 3. Síntesis offline de CloudFormation (AWS CDK v2 -> cdk.out/)
uv run python -m infra.app

# 4. Suite completa de pruebas offline (CDK, moto DynamoDB/KMS/Scheduler, Hypothesis, clean-room)
uv run pytest -v

# 5. Benchmark reproducible Simula V3.1 (discovery -> holdout congelado + Opt 3 hold + d* + 8-block telemetry)
uv run python -m shopify_codi.simula.benchmark --seed 20261214 --discovery-n 120 --holdout-n 60

# 6. Motor determinista Decimal de sensibilidad (TCO, d*, Burst Coalescing en moto, Estrés PN)
uv run python -m shopify_codi.simula.sensitivity --seed 20261214 --format table
```

**Límites operativos vigentes:** Prohibido ejecutar `cdk deploy`, llamadas contra `https://api.pey.mx` o tiendas Shopify reales con datos de prueba sin autorización expresa, operaciones con dinero real o exposición de secretos en código, logs o artefactos exportados.
