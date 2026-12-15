# Paquete de Contexto · Conector Shopify–Pey CoDi (Para Gemini Deep Research)

Paquete conciso de contexto para acompañar [`PROMPT_NEON_ALTO_SHOPIFY_MX.md`](PROMPT_NEON_ALTO_SHOPIFY_MX.md) en modo **Neon Alto**. Separa estrictamente evidencia verificada de antecedentes, hipótesis, supuestos sintéticos y brechas desconocidas. Ningún monto utiliza el símbolo de dólar; toda cifra monetaria se expresa con código ISO (`MXN` o `USD`).

---

## 1. `HECHO` (Verificado en fuentes primarias o en el código implementado)

1. **Reglas y premio del Bounty (al corte de diciembre de 2026):**
   - `pey.build/prizes` y `hackatonmexico.com/reglas` (§§15.2–15.11) publican un reto específico de Shopify dotado con **MXN 60,000** en efectivo más 12 meses gratuitos del plan MAX de Pey (sujeto a entrega ganadora y términos de cesión/licencia de las bases).
   - El stack AWS especificado para el entregable es **AWS CDK**, **Amazon API Gateway**, **AWS Lambda en Python** y **Amazon DynamoDB**.
2. **Restricciones de Shopify y capacidades implementadas en el conector (`work/shopify_codi_bounty/`):**
   - Sin aprobación como **Shopify Payments Partner**, una extensión nativa dentro del *checkout* de pagos no está habilitada para terceros; por ello, el conector opera como **Shopify Custom App** a nivel tienda.
   - El conector implementado ingiere `orders/create`, `draft_orders/create` y `orders/cancelled` verificando `X-Shopify-Hmac-Sha256` sobre bytes crudos, expone una sesión post-checkout / *draft order* (`/checkout/session/{order_token}`), emite cobros CoDi en Pey (`POST /codi/qr` y `POST /codi/pn` con `phoneNumber` de 10 dígitos efímero en memoria), verifica `Standard Webhooks` más consulta activa `GET /transaction/{id}`, ejecuta transiciones idempotentes en DynamoDB single-table (`ConditionExpression` + `TransactWriteItems` + outbox `RECONCILE#SHOPIFY_SYNC`), y concilia en Shopify Admin GraphQL (`draftOrderComplete` seguido de `orderMarkAsPaid`) manejando pagos parciales, fraccionados, sobrepagos (`NEEDS_REVIEW`) y pagos tardíos.
   - En la línea base inicial previa al informe DR, la plantilla AWS CDK (`infra/stack.py`) sintetizaba 1 tabla DynamoDB (`PAY_PER_REQUEST`, PITR, TTL, `GSI1`, `GSI2`), 4 funciones Lambda Python 3.11, API Gateway REST, regla EventBridge cada 1 minuto y 4 parámetros de Secrets Manager; tras el endurecimiento V2/V3, `infra/stack.py` opera sobre **`Python 3.13` en `arm64`**, **HTTP API v2**, **1 sola llave `AWS KMS CMK`** con cifrado de sobre en DynamoDB y **EventBridge Scheduler bajo demanda** (`ActionAfterCompletion="DELETE"`).
3. **Marco regulatorio vigente de topes en México (`[HECHO]` — nota de actualización V3 sobre Circular 2/2025 y CNBV MTU):**
   - **Tope duro Banxico Circular 2/2025 (DOF 21 feb. 2025, reforma a Circular 14/2017):** Elevó el tope obligatorio para generar y recibir Mensajes de Cobro CoDi de `1,500 UDIs` (texto previo a 2025 citado en `DR_FALSACION_SHOPIFY_CODI.pdf` como `MXN 8,000.00`) a **`6,000 UDIs`** (`~MXN 52,000–53,900` a dic. 2026). El conector V3 corrige el tope duro a `CODI_CAP_CENTAVOS = 5_200_000` centavos (`MXN 52,000.00`) para evitar falsos rechazos `HTTP 422` en pedidos válidos como `MXN 10,000.00`.
   - **Aviso suave no bloqueante CNBV MTU (vigente 1 oct. 2025):** Fija un **Monto Transaccional del Usuario (MTU)** por omisión de **`1,500 UDIs`** (`~MXN 12,800–13,300`; umbral configurable no bloqueante `MTU_ADVISORY_CENTAVOS = 1_280_000` centavos = `MXN 12,800.00`), además de un tope mensual de **`750 UDIs` (`~MXN 6,656`)** en cuentas digitales simplificadas Nivel 1. En la banda `MXN 12,801–52,000`, el conector emite `exceeds_mtu_advisory = True` y `advisory_fallback_rail` sin bloquear `QR`/`PN`.
4. **Indicadores oficiales públicos de CoDi en México (Banxico):**
   - El *Informe Anual sobre las Infraestructuras de los Mercados Financieros* de Banxico registró **4.4 millones** de operaciones CoDi en México durante **2025**.
   - El cuadro **SIE CF882** de Banxico registraba al **24 de noviembre de 2026** un acumulado histórico de **1,149,445** cuentas que habían realizado al menos un cobro CoDi.
5. **Censos Económicos de México (INEGI):**
   - Los resultados definitivos de los Censos Económicos 2024 contabilizaron **5,468,180** unidades económicas del sector privado y paraestatal (`95.4%` microempresas), y la medición preliminar de economía informal 2024 estimó **54.4%** de ocupación informal.

---

## 2. `ANTECEDENTE` (Referencias históricas o internacionales no extrapolables)

1. **Proyección ABM de 2019:** La Asociación de Bancos de México proyectó en 2019 que 37 millones de cuentahabientes usarían CoDi hacia 2022; la cifra sirve únicamente como antecedente histórico de expectativa, no como adopción actual.
2. **Pix en Brasil y estudio comparativo (BIS / Yale):** El rápido despliegue de Pix en Brasil (casi 80 mil millones de transacciones en 2025) estuvo ligado a la participación obligatoria de bancos grandes y operación directa de infraestructura por el banco central; no es extrapolable de forma automática a la adopción comercial de CoDi en México.
3. **Datasets públicos extranjeros de e-commerce:** El *Brazilian E-Commerce Public Dataset by Olist* (Brasil, 2016–2018, en BRL) y el *UCI Online Retail Dataset* (Reino Unido, 2010–2011, en GBP) son únicamente candidatos estructurales para formas de canasta o tiempos asíncronos; no reflejan conversión ni fricción bancaria mexicana.

---

## 3. `HIPÓTESIS` (Afirmaciones falsables a someter a escrutinio en Deep Research)

- **H1 (Viabilidad de Custom App post-checkout):** Un flujo post-checkout (`orders/create` en estado `pending`) o de factura (`draft_orders/create`) permite cobrar con CoDi vía Pey en tiendas Shopify mexicanas sin aprobación de Shopify Payments Partner, manteniendo una fricción aceptable para comercios pequeños y medianos.
- **H2 (Selección adaptativa QR vs PN):** Seleccionar dinámicamente `POST /codi/pn` en superficies móviles con teléfono válido y `POST /codi/qr` en escritorio o tras fallos previos de `PN` (`ContextualChannelBandit`) incrementa la tasa de completado frente a mostrar siempre QR estático, al reducir el abandono por captura de pantalla en *webviews* móviles.
- **H3 (Sondeo consciente de densidad de riesgo):** Desplazar el primer sondeo `GET /transaction/{id}` detrás de una ventana de gracia (`18 s` para `PN`, `22 s` para `QR`) y concentrar sondeos en los primeros `90 s` (`HazardAwarePollScheduler`) reduce drásticamente el consumo de Lambda/API respecto a sondeo fijo cada `30 s`, sin sacrificar la latencia `P95` de recuperación ante webhooks caídos.
- **H4 (Economía operativa vs PSPs):** El costo por transacción de operar el conector serverless en AWS más las tarifas de Pey puede competir contra pasarelas establecidas en México (MercadoPago, Conekta, Openpay, Stripe) en comercios con fricción de comisiones por tarjeta o rechazo de tarjetas.

---

## 4. `SUPUESTO` (Parámetros provisionales del simulador `Simula`, sin medición de campo)

Los siguientes parámetros fueron fijados únicamente para pruebas algorítmicas offline en `src/shopify_codi/simula/generator.py` y **no** representan frecuencias empíricas observadas en México:

- **Distribución de superficies:** `35%` `mobile_inapp_webview`, `40%` `mobile_browser`, `25%` `desktop_browser`.
- **Disponibilidad de teléfono válido:** `76%` de las órdenes cuentan con número móvil MX de 10 dígitos al momento del checkout.
- **Rangos de ticket simulados:** `low_150_499` (`MXN 150`–`499`, `35%`), `mid_500_1999` (`MXN 500`–`1,999`, `40%`), `high_2000_12800` (`MXN 2,000`–`12,800`, `25%`), además de subconjuntos de verificación regulatoria `mtu_advisory_12801_52000` (`MXN 12,801`–`52,000`) y `high_cap_gt_52000` (`MXN 52,500`–`75,000`).
- **Tasas contrafactuales de completado en `happy_path`:** en `mobile_inapp_webview`, `QR` = `0.45` (`24–62 s`) y `PN` = `0.90` (`6–16 s`); en `mobile_browser` tickets bajo/medio `QR` = `0.54` y `PN` = `0.90`, mientras que en ticket alto `QR` = `0.84` y `PN` = `0.48`; en `desktop_browser`, `QR` = `0.92` (`7–18 s`) y `PN` = `0.68` (`14–32 s`).
- **Pesos de modos de estrés sintéticos:** `54%` `happy_path`, `12%` `dropped_webhook`, `4%` cada uno para `duplicate_webhook`, `out_of_order_webhook_before_issue_ack`, `partial_single_payment`, `split_multi_payment_exact`, `pn_failed_pre_send`; `3%` cada uno para `overpayment_same_qr`, `issuance_timeout_outcome_unknown`, `bank_app_dropoff`, `late_payment_after_expiry`; `2%` `invalid_hmac_attack`.

---

## 5. `DESCONOCIDO` (Brechas críticas abiertas para investigar en Deep Research)

1. **Tasa real de conversión y abandono en comercios Shopify de México** cuando se cobra fuera del checkout nativo (`orders/create` en estado `pending` o `DraftOrder`) frente a pasarelas integradas.
2. **Frecuencia real de fallos de CoDi Push (`PN`) por banco mexicano** (rechazos previos `4xx`, notificaciones bloqueadas, enrolamiento inactivo del pagador y límites diarios).
3. **Proporción real de tráfico Shopify en México procedente de *webviews* sociales** (Instagram/TikTok/Facebook) y abandono real al enfrentar un QR en el mismo dispositivo.
4. **Tarifas vigentes reales y participación de mercado de sustitutos en Shopify México** (MercadoPago, Conekta, Openpay, Stripe, SPEI automatizado, OXXO Pay, transferencia manual por WhatsApp).
5. **Existencia de datasets públicos abiertos de e-commerce mexicano** con marcas de tiempo, métodos de pago o cancelaciones que puedan reemplazar o calibrar los supuestos de `Simula`.
6. **Sensibilidad real de costos AWS en producción** (`Secrets Manager`, invocaciones de `EventBridge` cada 1 minuto en despliegue por tienda vs arquitectura multitenant, y costo de soporte ante excepciones `NEEDS_REVIEW`).
