# Comparativa Arquitectónica (V1 -> V2 -> V3) y Análisis de Sensibilidad

Este documento consolida la evolución arquitectónica del conector **Shopify–Pey CoDi** desde la línea base inicial (**V1**), pasando por la refactorización *multitenant* de costo en nube (**V2**, `-98.15%` en factura AWS a bajo volumen), hasta el endurecimiento algorítmico de alto retorno (**V3 / V3.1**), junto con el análisis de sensibilidad determinista (`simula.sensitivity`, semilla `20261214`) y la evaluación de liberación de inventario en `simula.benchmark`.

> **Regla epistemológica:** Cada afirmación y tabla distingue explícitamente entre **`[HECHO]`** (verificado en fuentes primarias de AWS, Banco de México, CNBV, Pey/Shopify o en el código e infraestructura de este repositorio), **`[ANTECEDENTE]`** (referencia histórica o externa de [`DR_FALSACION_SHOPIFY_CODI.pdf`](deep_research/DR_FALSACION_SHOPIFY_CODI.pdf)), **`[HIPÓTESIS]`** (afirmación falsable sobre desempeño comercial), **`[SUPUESTO]`** (parámetro sintético de modelado económico o de tráfico) y **`[DESCONOCIDO]`** (brecha sin evidencia pública vigente). Todos los montos se expresan en `MXN` o `USD` sin símbolos monetarios ambiguos.

---

## 1. Evolución Arquitectónica: V1 -> V2 (`-98%` AWS) -> V3 (Optimización Algorítmica)

### 1.1 Línea base V1 (*Baseline Compliant AWS*)

**`[ANTECEDENTE]` / `[SUPUESTO]`** Conforme al análisis de costos de la auditoría de falsación ([`DR_FALSACION_SHOPIFY_CODI.pdf`](deep_research/DR_FALSACION_SHOPIFY_CODI.pdf), pp. 31–33), la arquitectura inicial **V1** operaba como pila aislada por tienda (sin compartición de capa gratuita de AWS entre comercios):

- **Ingress:** Amazon API Gateway REST API (`USD 3.50` por millón de peticiones, `6` peticiones por orden).
- **Cómputo:** AWS Lambda sobre `Python 3.11` x86 (`256 MB`, `0.35 s` por invocación, `7` invocaciones por orden = `0.6125 GB-s/orden`; tarifa `USD 0.0000166667/GB-s` + `USD 0.20/M` invocaciones).
- **Secretos:** `4` secretos dedicados por tienda en AWS Secrets Manager (`USD 0.40/secreto/mes` = **`USD 1.60/mes`** = **`MXN 31.88/mes`** al FIX Banxico del 11 dic. 2026 de `19.9222 MXN/USD`, más llamadas de caché tibia). Este piso fijo absorbía **`93.7%`–`94.8%`** de la factura AWS a `100` órdenes/mes.
- **Programación de conciliación:** Regla `EventBridge rate(1 minute)` ejecutada continuamente (`43,200` invocaciones vacías/mes a `0.25 GB × 0.20 s` = `2,160 GB-s/mes`, `21,600` RRU en DynamoDB y `64,800 KB` de registros ociosos en CloudWatch).
- **Factura AWS resultante (V1, modelo `Decimal` exacto vs DR):** **`MXN 34.02/tienda/mes`** a `100` órdenes (`MXN 34.03` en DR p. 32), **`MXN 35.51/tienda/mes`** a `1,000` órdenes (`MXN 35.50` en DR) y **`MXN 50.44/tienda/mes`** a `10,000` órdenes (`MXN 50.40` en DR). En TCO operativo completo se suman `6%` de tasa de excepciones a `MXN 24.00/caso` y `2 h/mes` de ingeniería aislada por tienda (`MXN 1,600.00/mes`).

### 1.2 Arquitectura V2 (*Multitenant* AWS, `-98.15%` en factura nube)

**`[HECHO]`** La arquitectura **V2** implementada en [`infra/stack.py`](../infra/stack.py) y [`src/shopify_codi/storage/kms_envelope.py`](../src/shopify_codi/storage/kms_envelope.py) conserva cumplimiento contractual como *despliegue autoalojado / multitenant controlado* y elimina los costos fijos ociosos de V1:

- **HTTP API v2 (`ShopifyCodiHttpApi`):** Sustituye REST API por HTTP API v2 (`USD 1.00/M`, `-71.4%`), Payload `2.0`, CORS nativo para UI Extensions y `HttpIamAuthorizer` en `POST /reconcile/run`.
- **Lambda `Python 3.13` sobre `arm64` (Graviton2):** Elimina la obsolescencia programada de `Python 3.11` (30 jun. 2027) y recorta `-20%` el costo por GB-s (`USD 0.0000133334/GB-s`).
- **Cifrado de sobre con `1 AWS KMS CMK` + DynamoDB:** Reemplaza los `4` secretos por tienda en Secrets Manager por **una sola llave maestra `AWS KMS CMK`** (`enable_key_rotation=True`, `RemovalPolicy.RETAIN`) con `AES-256-GCM` (`AAD = <shop_domain>:v<config_version>`) almacenado en `ShopifyCodiTable` (`MERCHANT#<shop>#CONFIG`) y caché en memoria con TTL de `300 s` (`SECRET_CACHE_TTL_SECONDS`). El modelo `Decimal` de sensibilidad incluye además `+1` secreto de plataforma (`USD 0.40/mes`) conforme a la nota al pie de DR p. 33.
- **EventBridge Scheduler bajo demanda:** Sustituye `rate(1 minute)` por disparos únicos `at(...)` en `ScheduleGroup` `ShopifyCodiReconcileGroup` con `ActionAfterCompletion="DELETE"` (**`0`** invocaciones ociosas y capa gratuita de `14 M/mes`).
- **Factura AWS resultante (V2, `S = 50` tiendas):** Baja de `MXN 34.02` a **`MXN 0.63/tienda/mes`** a `100` órdenes (**`-98.15%`**), **`MXN 1.25/tienda/mes`** a `1,000` órdenes (idéntico a DR p. 33) y **`MXN 8.81/tienda/mes`** a `10,000` órdenes (`MXN 8.85` en DR).

### 1.3 Optimización Algorítmica V3 (Alto ROI sin alterar `infra/stack.py`)

**`[HECHO]`** La ronda **V3** introduce tres optimizaciones algorítmicas sobre el núcleo Python manteniendo intacta la infraestructura CDK V2 (`tests/test_infra_cdk.py` sin regresiones):

1. **Opt 1 — Enrutamiento de 3 brazos consciente de riesgo y `d*` (`ContextualChannelBandit` en [`optimizer/channel_bandit.py`](../src/shopify_codi/optimizer/channel_bandit.py)):**
   - Extiende el bandit contextual Beta-Bernoulli UCB a **`("QR", "PN", "PAYMENT_LINK")`** cuando `enable_payment_link_arm=True` / `ENABLE_3ARM_ROUTING=true`, preservando el modo predeterminado de 2 brazos (`QR`, `PN`) y `observation_mode` para compatibilidad retroactiva.
   - Calcula en tiempo real `d* = (reference_psp_fee_mxn - codi_var_cost_mxn) / (ticket_mxn * gross_margin - codi_var_cost_mxn)` mediante `compute_context_d_star`. Cuando `ticket_centavos >= 200_000` (`MXN 2,000.00`) o `d* < d_star_tighten_threshold` (`2.0%`), modula proporcionalmente la exploración (`effective_kappa` con piso `0.25 * kappa`), reduce `effective_min_exploration_pulls` (hasta `0` si `d* < 0.005` y existe señal empírica en cubetas padre) y aplica *Empirical Bayes pooling* sobre cubetas frías (`eb_prior_strength = 4.0` en aprendizaje, `6.0` congelado).
   - **Cortacircuitos `PN` de dos niveles:** Mantiene el umbral global (`> 25%` en ventana de `50` intentos `PN`, mínimo `25` muestras) y agrega un cortacircuitos endurecido para ticket alto / `d*` estrecho (`is_high_ticket_pn_circuit_open`: **`> 12%`** sobre ventana de **`25`** intentos, mínimo **`10`** muestras).
   - **Preservación regulatoria intacta:** Mantiene el tope duro **Banxico Circular 2/2025** en **`6,000 UDIs` = `5_200_000` centavos (`MXN 52,000.00`)** y el aviso no bloqueante **CNBV MTU** en **`1,500 UDIs` = `1_280_000` centavos (`MXN 12,800.00`)**.
2. **Opt 2 — Coalescencia masiva y sondeo adaptativo de riesgo ([`optimizer/poll_scheduler.py`](../src/shopify_codi/optimizer/poll_scheduler.py) y [`services/reconciliation_service.py`](../src/shopify_codi/services/reconciliation_service.py)):**
   - `plan_coalesced_batches` agrupa intentos abiertos `QR`/`PN` por `(shop_domain, bank_account_id)` dentro de `coalesce_window_seconds = 15` (`coalesce_min_batch_size = 2`) **únicamente** cuando al menos un intento ya está vencido (`due_epoch <= now_epoch`), preservando la tasa de cero sondeos sub-gracia (`SubGrace0% = 100.00%`).
   - `ReconciliationService` ejecuta barridos paginados `GET /transaction/bank-account/{id}` (o `/transaction/api-key` con filtro estricto de `shop_domain` en `externalMetadata`) hasta `80` registros por página (`coalesce_max_pages = 5`), con respaldo seguro a `GET` individual ante `HTTP 404` (`endpoint_supported=False`), truncamiento o error.
   - `HazardAwarePollScheduler` conserva la gracia inicial (`22 s` QR/Payment Link, `18 s` PN) y acelera los intervalos en tickets altos (`>= 200_000` centavos): **`10 s`** en pico activo (`<= 90 s`) y **`60 s`** en cola tardía (`> 300 s`), manteniendo intacta la cadencia `22/18/15/30/60/120` en tickets menores.
3. **Opt 3 — TTL adaptativo de retención de inventario (`compute_adaptive_hold_ttl_seconds` en [`optimizer/poll_scheduler.py`](../src/shopify_codi/optimizer/poll_scheduler.py) y [`services/checkout_service.py`](../src/shopify_codi/services/checkout_service.py)):**
   - Ajusta la expiración de inventario `Committed` según superficie y canal antes de ejecutar `orderCancel(reason: DECLINED, restock: true)`: **`300 s`** en `mobile_inapp_webview`, **`540 s`** en `mobile_browser`, **`900 s`** en `desktop_browser` y `PAYMENT_LINK`, y **`>= 360 s`** en `PN` (piso exigido por Pey OpenAPI).

### 1.4 Comparativa consolidada V1 vs V2 vs V3

| Dimensión | V1 (*Baseline Compliant*) `[ANTECEDENTE]` | V2 (*Multitenant* AWS) `[HECHO]` | V3 (*Optimización Algorítmica*) `[HECHO]` |
| --- | --- | --- | --- |
| **Ingress HTTP** | API Gateway REST (`USD 3.50/M`) | HTTP API v2 (`USD 1.00/M`, `-71.4%`) | HTTP API v2 (`USD 1.00/M`, + `window_seconds` en `/reconcile/run`) |
| **Cómputo Lambda** | `Python 3.11` x86 (`USD 0.0000166667/GB-s`) | `Python 3.13` `arm64` Graviton2 (`-20%` GB-s) | `Python 3.13` `arm64` (`6.7429` inv/orden con coalescencia) |
| **Secretos / Cifrado** | `4` Secrets Manager/tienda (`USD 1.60/mes`) | `1 KMS CMK` + sobre AES-GCM DynamoDB + caché `300 s` | `1 KMS CMK` + resolución de cliente cacheada por tienda en barrido |
| **Scheduler** | `EventBridge rate(1 minute)` (`43,200` ociosas/mes) | EventBridge Scheduler `at(...)` (`0` ociosas, `14 M` gratis) | Scheduler `at(...)` + coalescencia en ventana `15 s` (`<= 80/pág.`) |
| **Enrutamiento CoDi** | Reglas estáticas | Bandit 2 brazos (`QR`, `PN`) + breaker `25%/50` | Bandit 3 brazos (`QR`, `PN`, `PAYMENT_LINK`), `d*`-aware (`effective_kappa`), breaker `25%/50` + `12%/25` |
| **Cadencia Sondeo** | Fija `30 s` / `60 s` | `22/18/15/30/60/120 s` uniforme | Gracia `22/18 s` + `10 s` / `60 s` acelerado en ticket `>= MXN 2,000` |
| **TTL Inventario** | `900 s` fijo | `900 s` QR / `360 s` PN | Adaptativo por superficie (`300 s` webview, `540 s` móvil, `900 s` desktop) |
| **Factura AWS (`100` ord × `50` tiendas)** | `MXN 34.02/tienda/mes` | `MXN 0.63/tienda/mes` (`-98.15%`) | `MXN 0.63/tienda/mes` (`-98.15%`) |
| **TCO Total (`100` ord × `50` tiendas)** | `MXN 1,778.02/tienda/mes` | `MXN 168.63/tienda/mes` | `MXN 158.63/tienda/mes` (`-MXN 10.00/tienda` vs V2) |

---

## 2. Análisis de Sensibilidad Reproducible (`simula.sensitivity`)

**`[HECHO]`** Todos los resultados de esta sección fueron generados con precisión exacta `decimal.Decimal` (`ROUND_HALF_UP`, `FX = 19.9222 MXN/USD`) mediante el comando reproducible:

```bash
uv run python -m shopify_codi.simula.sensitivity --seed 20261214 --format table
```

### 2.1 Superficie 1: TCO en Nube AWS y TCO Operativo Total (`[SUPUESTO]` + `[HECHO]` de tarifas AWS)

Distingue la **factura pura de AWS** (`V1 AWS`, `V2 AWS`, `V3 AWS`) del **TCO operativo total por tienda/mes**, que incorpora:
- **`[SUPUESTO]` Excepciones operativas:** `6.0% × MXN 24.00/caso` en V1 (`MXN 1.44/orden`), `2.0% × MXN 20.00/caso` en V2 (`MXN 0.40/orden`) y `1.5% × MXN 20.00/caso` en V3 (`MXN 0.30/orden`) gracias al breaker `d*` de dos niveles y TTL adaptativo.
- **`[SUPUESTO]` Ingeniería de mantenimiento:** `MXN 1,600.00/tienda/mes` (`2 h` a `MXN 800/h`) en V1 aislado vs `MXN 6,400.00 / S` (`8 h/mes` de plataforma compartida amortizadas entre `S` tiendas) en V2 y V3.

| Ord/Mes | Tiendas (`S`) | V1 AWS | V2 AWS | V3 AWS | V1 Full TCO | V2 Full TCO | V3 Full TCO | Ahorro V3 vs V2 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `100` | `1` | `MXN 34.02` | `MXN 27.96` | `MXN 27.96` | `MXN 1778.02` | `MXN 6467.96` | `MXN 6457.96` | `MXN 10.00` |
| `100` | `10` | `MXN 34.02` | `MXN 2.86` | `MXN 2.86` | `MXN 1778.02` | `MXN 682.86` | `MXN 672.86` | `MXN 10.00` |
| `100` | `50` | `MXN 34.02` | `MXN 0.63` | `MXN 0.63` | `MXN 1778.02` | `MXN 168.63` | `MXN 158.63` | `MXN 10.00` |
| `100` | `200` | `MXN 34.02` | `MXN 0.21` | `MXN 0.21` | `MXN 1778.02` | `MXN 72.21` | `MXN 62.21` | `MXN 10.00` |
| `100` | `1000` | `MXN 34.02` | `MXN 0.10` | `MXN 0.10` | `MXN 1778.02` | `MXN 46.50` | `MXN 36.50` | `MXN 10.00` |
| `500` | `1` | `MXN 34.68` | `MXN 28.24` | `MXN 28.24` | `MXN 2354.68` | `MXN 6628.24` | `MXN 6578.24` | `MXN 50.00` |
| `500` | `10` | `MXN 34.68` | `MXN 3.14` | `MXN 3.14` | `MXN 2354.68` | `MXN 843.14` | `MXN 793.14` | `MXN 50.00` |
| `500` | `50` | `MXN 34.68` | `MXN 0.90` | `MXN 0.90` | `MXN 2354.68` | `MXN 328.90` | `MXN 278.90` | `MXN 50.00` |
| `500` | `200` | `MXN 34.68` | `MXN 0.49` | `MXN 0.49` | `MXN 2354.68` | `MXN 232.49` | `MXN 182.49` | `MXN 50.00` |
| `500` | `1000` | `MXN 34.68` | `MXN 0.45` | `MXN 0.45` | `MXN 2354.68` | `MXN 206.85` | `MXN 156.85` | `MXN 50.00` |
| `1000` | `1` | `MXN 35.51` | `MXN 28.58` | `MXN 28.58` | `MXN 3075.51` | `MXN 6828.58` | `MXN 6728.58` | `MXN 100.00` |
| `1000` | `10` | `MXN 35.51` | `MXN 3.48` | `MXN 3.48` | `MXN 3075.51` | `MXN 1043.48` | `MXN 943.48` | `MXN 100.00` |
| `1000` | `50` | `MXN 35.51` | `MXN 1.25` | `MXN 1.25` | `MXN 3075.51` | `MXN 529.25` | `MXN 429.25` | `MXN 100.00` |
| `1000` | `200` | `MXN 35.51` | `MXN 0.84` | `MXN 0.84` | `MXN 3075.51` | `MXN 432.84` | `MXN 332.84` | `MXN 100.00` |
| `1000` | `1000` | `MXN 35.51` | `MXN 1.11` | `MXN 1.10` | `MXN 3075.51` | `MXN 407.51` | `MXN 307.50` | `MXN 100.01` |
| `5000` | `1` | `MXN 42.14` | `MXN 31.36` | `MXN 31.36` | `MXN 8842.14` | `MXN 8431.36` | `MXN 7931.36` | `MXN 500.00` |
| `5000` | `10` | `MXN 42.14` | `MXN 6.26` | `MXN 6.25` | `MXN 8842.14` | `MXN 2646.26` | `MXN 2146.25` | `MXN 500.01` |
| `5000` | `50` | `MXN 42.14` | `MXN 4.09` | `MXN 4.08` | `MXN 8842.14` | `MXN 2132.09` | `MXN 1632.08` | `MXN 500.01` |
| `5000` | `200` | `MXN 42.14` | `MXN 5.56` | `MXN 5.50` | `MXN 8842.14` | `MXN 2037.56` | `MXN 1537.50` | `MXN 500.06` |
| `5000` | `1000` | `MXN 42.14` | `MXN 6.59` | `MXN 6.53` | `MXN 8842.14` | `MXN 2012.99` | `MXN 1512.93` | `MXN 500.06` |
| `10000` | `1` | `MXN 50.44` | `MXN 34.59` | `MXN 34.58` | `MXN 16050.44` | `MXN 10434.59` | `MXN 9434.58` | `MXN 1000.01` |
| `10000` | `10` | `MXN 50.44` | `MXN 9.49` | `MXN 9.48` | `MXN 16050.44` | `MXN 4649.49` | `MXN 3649.48` | `MXN 1000.01` |
| `10000` | `50` | `MXN 50.44` | `MXN 8.81` | `MXN 8.75` | `MXN 16050.44` | `MXN 4136.81` | `MXN 3136.75` | `MXN 1000.06` |
| `10000` | `200` | `MXN 50.44` | `MXN 12.17` | `MXN 12.04` | `MXN 16050.44` | `MXN 4044.17` | `MXN 3044.04` | `MXN 1000.13` |
| `10000` | `1000` | `MXN 50.44` | `MXN 13.19` | `MXN 13.07` | `MXN 16050.44` | `MXN 4019.59` | `MXN 3019.47` | `MXN 1000.12` |

**Lectura crítica de TCO (`[HECHO]` del modelo):**
- En **factura pura AWS**, V2 y V3 superan a V1 en las `25` celdas de la malla (de `-17.8%` en `1` tienda/`100` órdenes hasta **`-98.15%`** en `50` tiendas/`100` órdenes y `-99.71%` en `1,000` tiendas/`100` órdenes). La reducción adicional de nube de V3 frente a V2 (`MXN 0.01`–`0.13/tienda/mes` en volumen alto) proviene de bajar de `7` a `6.7429` invocaciones Lambda/orden, de `10` a `9.76` RRU/orden y de `15` a `14.4857 KB` de logs/orden por coalescencia.
- En **TCO operativo completo**, cuando **`S = 1` tienda única con `<= 1,000` órdenes/mes**, V1 resulta más económico en el modelo (`MXN 1,778.02` vs `MXN 6,457.96` en V3) porque la plataforma compartida amortiza `MXN 6,400.00/mes` de ingeniería sobre un solo comercio (frente a `MXN 1,600.00` en despliegue aislado simple). A partir de **`S >= 10` tiendas** (para cualquier volumen) o desde **`5,000` órdenes/mes** aun en `S = 1` (`MXN 7,931.36` V3 vs `MXN 8,842.14` V1), la arquitectura V3 domina en TCO total y ahorra **`MXN 10.00` a `MXN 1,000.13/tienda/mes`** frente a V2 gracias a la caída de excepciones (`1.5%` vs `2.0%`).

### 2.2 Superficie 2: Elasticidad de Punto de Equilibrio `d*` (`Ticket × Margen × 7 PSPs`)

**`[HECHO]`** La cota `d*` mide la caída relativa máxima de conversión tolerable antes de que CoDi destruya utilidad bruta frente a un riel alterno (`codi_var_cost_mxn = MXN 1.44`, `IVA = 1.16`):

```text
d* = (Comision_PSP - Costo_Var_CoDi) / (Ticket * Margen_Bruto - Costo_Var_CoDi)
```

Matriz completa de **`140` celdas** (`5` tickets × `4` márgenes `0.25`, `0.35`, `0.40`, `0.50` × `7` comparadores PSP):

| Ticket (`MXN`) | Nivel Regulatorio | Comparador PSP | Comisión PSP | Ahorro Neto | `d*` (`M=25%`) | `d*` (`M=35%`) | `d*` (`M=40%`) | `d*` (`M=50%`) |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `350.00` | `within_mtu` | Shopify Payments Basic (`3.5% + MXN 3.00`) | `MXN 15.25` | `MXN 13.81` | `16.05%` | `11.41%` | `9.97%` | `7.96%` |
| `350.00` | `within_mtu` | Shopify Payments Grow (`3.4% + MXN 3.00`) | `MXN 14.90` | `MXN 13.46` | `15.64%` | `11.12%` | `9.71%` | `7.76%` |
| `350.00` | `within_mtu` | Shopify Payments Advanced (`3.3% + MXN 3.00`) | `MXN 14.55` | `MXN 13.11` | `15.23%` | `10.83%` | `9.46%` | `7.55%` |
| `350.00` | `within_mtu` | Conekta SPEI Promo (`MXN 7.00 + IVA = MXN 8.12`) | `MXN 8.12` | `MXN 6.68` | `7.76%` | `5.52%` | `4.82%` | `3.85%` |
| `350.00` | `within_mtu` | Conekta SPEI Regular (`MXN 12.50 + IVA = MXN 14.50`) | `MXN 14.50` | `MXN 13.06` | `15.18%` | `10.79%` | `9.43%` | `7.52%` |
| `350.00` | `within_mtu` | Openpay SPEI (`MXN 8.00 + IVA = MXN 9.28`) | `MXN 9.28` | `MXN 7.84` | `9.11%` | `6.48%` | `5.66%` | `4.52%` |
| `350.00` | `within_mtu` | Mercado Pago Checkout Pro Inmediato + 2% Basic | `MXN 25.17` | `MXN 23.73` | `27.57%` | `19.60%` | `17.13%` | `13.67%` |
| `886.00` | `within_mtu` | Shopify Payments Basic (`3.5% + MXN 3.00`) | `MXN 34.01` | `MXN 32.57` | `14.80%` | `10.55%` | `9.23%` | `7.38%` |
| `886.00` | `within_mtu` | Shopify Payments Grow (`3.4% + MXN 3.00`) | `MXN 33.12` | `MXN 31.68` | `14.40%` | `10.27%` | `8.98%` | `7.18%` |
| `886.00` | `within_mtu` | Shopify Payments Advanced (`3.3% + MXN 3.00`) | `MXN 32.24` | `MXN 30.80` | `14.00%` | `9.98%` | `8.73%` | `6.97%` |
| `886.00` | `within_mtu` | Conekta SPEI Promo (`MXN 7.00 + IVA = MXN 8.12`) | `MXN 8.12` | `MXN 6.68` | `3.04%` | `2.16%` | `1.89%` | `1.51%` |
| `886.00` | `within_mtu` | Conekta SPEI Regular (`MXN 12.50 + IVA = MXN 14.50`) | `MXN 14.50` | `MXN 13.06` | `5.93%` | `4.23%` | `3.70%` | `2.96%` |
| `886.00` | `within_mtu` | Openpay SPEI (`MXN 8.00 + IVA = MXN 9.28`) | `MXN 9.28` | `MXN 7.84` | `3.56%` | `2.54%` | `2.22%` | `1.78%` |
| `886.00` | `within_mtu` | Mercado Pago Checkout Pro Inmediato + 2% Basic | `MXN 57.59` | `MXN 56.15` | `25.52%` | `18.19%` | `15.91%` | `12.72%` |
| `2500.00` | `within_mtu` | Shopify Payments Basic (`3.5% + MXN 3.00`) | `MXN 90.50` | `MXN 89.06` | `14.28%` | `10.20%` | `8.92%` | `7.13%` |
| `2500.00` | `within_mtu` | Shopify Payments Grow (`3.4% + MXN 3.00`) | `MXN 88.00` | `MXN 86.56` | `13.88%` | `9.91%` | `8.67%` | `6.93%` |
| `2500.00` | `within_mtu` | Shopify Payments Advanced (`3.3% + MXN 3.00`) | `MXN 85.50` | `MXN 84.06` | `13.48%` | `9.62%` | `8.42%` | `6.73%` |
| `2500.00` | `within_mtu` | Conekta SPEI Promo (`MXN 7.00 + IVA = MXN 8.12`) | `MXN 8.12` | `MXN 6.68` | `1.07%` | `0.76%` | `0.67%` | `0.54%` |
| `2500.00` | `within_mtu` | Conekta SPEI Regular (`MXN 12.50 + IVA = MXN 14.50`) | `MXN 14.50` | `MXN 13.06` | `2.09%` | `1.50%` | `1.31%` | `1.05%` |
| `2500.00` | `within_mtu` | Openpay SPEI (`MXN 8.00 + IVA = MXN 9.28`) | `MXN 9.28` | `MXN 7.84` | `1.26%` | `0.90%` | `0.79%` | `0.63%` |
| `2500.00` | `within_mtu` | Mercado Pago Checkout Pro Inmediato + 2% Basic | `MXN 155.21` | `MXN 153.77` | `24.66%` | `17.60%` | `15.40%` | `12.32%` |
| `10000.00` | `within_mtu` | Shopify Payments Basic (`3.5% + MXN 3.00`) | `MXN 353.00` | `MXN 351.56` | `14.07%` | `10.05%` | `8.79%` | `7.03%` |
| `10000.00` | `within_mtu` | Shopify Payments Grow (`3.4% + MXN 3.00`) | `MXN 343.00` | `MXN 341.56` | `13.67%` | `9.76%` | `8.54%` | `6.83%` |
| `10000.00` | `within_mtu` | Shopify Payments Advanced (`3.3% + MXN 3.00`) | `MXN 333.00` | `MXN 331.56` | `13.27%` | `9.48%` | `8.29%` | `6.63%` |
| `10000.00` | `within_mtu` | Conekta SPEI Promo (`MXN 7.00 + IVA = MXN 8.12`) | `MXN 8.12` | `MXN 6.68` | `0.27%` | `0.19%` | **`0.17%`** | `0.13%` |
| `10000.00` | `within_mtu` | Conekta SPEI Regular (`MXN 12.50 + IVA = MXN 14.50`) | `MXN 14.50` | `MXN 13.06` | `0.52%` | `0.37%` | `0.33%` | `0.26%` |
| `10000.00` | `within_mtu` | Openpay SPEI (`MXN 8.00 + IVA = MXN 9.28`) | `MXN 9.28` | `MXN 7.84` | `0.31%` | `0.22%` | `0.20%` | `0.16%` |
| `10000.00` | `within_mtu` | Mercado Pago Checkout Pro Inmediato + 2% Basic | `MXN 608.84` | `MXN 607.40` | `24.31%` | `17.36%` | `15.19%` | `12.15%` |
| `25000.00` | `mtu_advisory` | Shopify Payments Basic (`3.5% + MXN 3.00`) | `MXN 878.00` | `MXN 876.56` | `14.03%` | `10.02%` | `8.77%` | `7.01%` |
| `25000.00` | `mtu_advisory` | Shopify Payments Grow (`3.4% + MXN 3.00`) | `MXN 853.00` | `MXN 851.56` | `13.63%` | `9.73%` | `8.52%` | `6.81%` |
| `25000.00` | `mtu_advisory` | Shopify Payments Advanced (`3.3% + MXN 3.00`) | `MXN 828.00` | `MXN 826.56` | `13.23%` | `9.45%` | `8.27%` | `6.61%` |
| `25000.00` | `mtu_advisory` | Conekta SPEI Promo (`MXN 7.00 + IVA = MXN 8.12`) | `MXN 8.12` | `MXN 6.68` | `0.11%` | `0.08%` | **`0.07%`** | `0.05%` |
| `25000.00` | `mtu_advisory` | Conekta SPEI Regular (`MXN 12.50 + IVA = MXN 14.50`) | `MXN 14.50` | `MXN 13.06` | `0.21%` | `0.15%` | `0.13%` | `0.10%` |
| `25000.00` | `mtu_advisory` | Openpay SPEI (`MXN 8.00 + IVA = MXN 9.28`) | `MXN 9.28` | `MXN 7.84` | `0.13%` | `0.09%` | `0.08%` | `0.06%` |
| `25000.00` | `mtu_advisory` | Mercado Pago Checkout Pro Inmediato + 2% Basic | `MXN 1516.10` | `MXN 1514.66` | `24.24%` | `17.31%` | `15.15%` | `12.12%` |

**Implicación algorítmica directa en V3 (`[HECHO]`):** Frente a tarjetas (`Shopify Payments` y `Mercado Pago Checkout Pro + 2%`), el ahorro en comisiones crece con el ticket y permite tolerar pérdidas de conversión de `6.61%` a `27.57%`. En contraste, frente a **SPEI directo de tarifa fija (`MXN 8.12`–`MXN 14.50`)**, el ahorro por transacción es fijo (`MXN 6.68`–`MXN 13.06`), por lo que en `MXN 10,000` (`M = 0.40`) **`d*` cae a `0.17%`** (y **`0.07%`** en `MXN 25,000`). Eso justifica matemáticamente por qué `ContextualChannelBandit` V3 reduce `effective_kappa` cuando `d* < 2.0%` y desactiva la exploración ciega (`effective_min_exploration_pulls = 0` tras señal padre) cuando `d* < 0.5%`: perder una sola orden de ticket alto por experimentar con un canal ruidoso anula el ahorro acumulado de cientos de órdenes.

### 2.3 Superficie 3: Pérdida de Webhooks × Ráfagas *Flash-Sale* en `moto` (V2 vs V3 Coalescing)

**`[HECHO]` / `[SUPUESTO]`** Ejecutado directamente contra `ReconciliationService` + `DynamoRepository` (`moto`) + `PeyCoDiClient` (`httpx.MockTransport` con `/transaction/bank-account/acct_burst_01`, `limit=80`) + `ShopifyAdminGraphQLClient` (`coalesce_window_seconds=15`, `limit=max(250, burst_size + 50)`):

| Drop% | Burst | V2 GETs | V3 GETs | Ahorrados | Reducción% | Webhooks Perdidos | V2 P50/P95 | V3 P50/P95 | Cero Doble Crédito |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `0.02` | `1` | `3` | `3` | `0` | `0.00%` | `0` | `N/A/N/A` | `N/A/N/A` | `OK` |
| `0.02` | `10` | `21` | `13` | `8` | `38.10%` | `0` | `N/A/N/A` | `N/A/N/A` | `OK` |
| `0.02` | `50` | `144` | `55` | `89` | `61.81%` | `0` | `N/A/N/A` | `N/A/N/A` | `OK` |
| `0.02` | `200` | `582` | `213` | `369` | `63.40%` | `3` | `5.0s/8.6s` | `8.0s/9.8s` | `OK` |
| `0.05` | `1` | `3` | `3` | `0` | `0.00%` | `0` | `N/A/N/A` | `N/A/N/A` | `OK` |
| `0.05` | `10` | `26` | `13` | `13` | `50.00%` | `1` | `3.0s/3.0s` | `5.0s/5.0s` | `OK` |
| `0.05` | `50` | `147` | `53` | `94` | `63.95%` | `3` | `11.0s/12.8s` | `8.0s/11.6s` | `OK` |
| `0.05` | `200` | `575` | `204` | `371` | `64.52%` | `14` | `6.5s/13.35s` | `4.5s/7.35s` | `OK` |
| `0.12` | `1` | `4` | `4` | `0` | `0.00%` | `0` | `N/A/N/A` | `N/A/N/A` | `OK` |
| `0.12` | `10` | `25` | `13` | `12` | `48.00%` | `0` | `N/A/N/A` | `N/A/N/A` | `OK` |
| `0.12` | `50` | `160` | `54` | `106` | `66.25%` | `2` | `8.0s/13.4s` | `9.0s/10.8s` | `OK` |
| `0.12` | `200` | `574` | `192` | `382` | `66.55%` | `26` | `7.0s/14.0s` | `6.5s/12.0s` | `OK` |
| `0.25` | `1` | `3` | `3` | `0` | `0.00%` | `1` | `11.0s/11.0s` | `11.0s/11.0s` | `OK` |
| `0.25` | `10` | `31` | `11` | `20` | `64.52%` | `4` | `6.0s/11.25s` | `4.0s/4.85s` | `OK` |
| `0.25` | `50` | `149` | `41` | `108` | **`72.48%`** | `15` | `3.0s/14.0s` | `6.0s/10.9s` | `OK` |
| `0.25` | `200` | `591` | `169` | **`422`** | `71.40%` | `49` | `6.0s/12.6s` | `4.0s/8.6s` | `OK` |

- **Resultados clave:** En las `16/16` celdas la conciliación mantuvo **`0` créditos dobles** (`OK`). Con `Burst = 1`, el planificador evita agrupar y mantiene paridad (`0.00%` de cambio); a partir de `Burst >= 10`, V3 recorta entre **`38.10%`** y **`72.48%`** de las llamadas HTTP `GET` hacia Pey (hasta **`422` llamadas ahorradas** en ráfaga de `200` órdenes con `25%` de pérdida de webhooks) y reduce la cola de latencia P95 hasta `7.35 s` (`5%`, `Burst = 200`) y `8.6 s` (`25%`, `Burst = 200`).

### 2.4 Superficie 4: Estrés de Falla Bancaria en `PN` (`5%` a `60%`)

**`[HECHO]` / `[SUPUESTO]`** Cohorte sintética determinista de `N = 100` órdenes por nivel (`M = 0.40`, tickets `350..10,000 MXN`, `Costo_Var_CoDi = MXN 1.44`, precalibración de `60` órdenes al `5%` de falla `PN` y reinicio de ventana del breaker antes de la ola de estrés):

| Falla PN% | Política | `Comp%` | Intentos `PN` | Breaker | Utilidad Bruta Neta | vs `StaticMobilePN` | vs `AlwaysQR` |
| ---: | --- | ---: | ---: | --- | ---: | ---: | ---: |
| `5.00%` | `AlwaysQR` | `75.00%` | `0` | `CLOSED` | `MXN 106972.80` | `MXN -8811.68` | `MXN 0.00` |
| `5.00%` | `StaticMobilePN` | `93.00%` | `59` | `CLOSED` | `MXN 115784.48` | `MXN 0.00` | `MXN 8811.68` |
| `5.00%` | `AdaptiveCodiPolicyV3` | `93.00%` | `64` | `CLOSED` | `MXN 116398.88` | **`MXN 614.40`** | `MXN 9426.08` |
| `15.00%` | `AlwaysQR` | `60.00%` | `0` | `CLOSED` | `MXN 72776.80` | `MXN -33050.08` | `MXN 0.00` |
| `15.00%` | `StaticMobilePN` | `83.00%` | `69` | `CLOSED` | `MXN 105826.88` | `MXN 0.00` | `MXN 33050.08` |
| `15.00%` | `AdaptiveCodiPolicyV3` | `82.00%` | `22` | `OPEN` | `MXN 102408.32` | **`MXN -3418.56`** | **`MXN 29631.52`** |
| `25.00%` | `AlwaysQR` | `65.00%` | `0` | `CLOSED` | `MXN 75527.20` | `MXN -11818.88` | `MXN 0.00` |
| `25.00%` | `StaticMobilePN` | `78.00%` | `63` | `CLOSED` | `MXN 87346.08` | `MXN 0.00` | `MXN 11818.88` |
| `25.00%` | `AdaptiveCodiPolicyV3` | `83.00%` | `23` | `OPEN` | `MXN 94513.28` | **`MXN 7167.20`** | `MXN 18986.08` |
| `40.00%` | `AlwaysQR` | `63.00%` | `0` | `CLOSED` | `MXN 75387.68` | `MXN -18323.36` | `MXN 0.00` |
| `40.00%` | `StaticMobilePN` | `79.00%` | `54` | `CLOSED` | `MXN 93711.04` | `MXN 0.00` | `MXN 18323.36` |
| `40.00%` | `AdaptiveCodiPolicyV3` | `84.00%` | `16` | `OPEN` | `MXN 96843.84` | **`MXN 3132.80`** | `MXN 21456.16` |
| `60.00%` | `AlwaysQR` | `69.00%` | `0` | `CLOSED` | `MXN 94833.44` | `MXN 23888.64` | `MXN 0.00` |
| `60.00%` | `StaticMobilePN` | `55.00%` | `71` | `CLOSED` | `MXN 70944.80` | `MXN 0.00` | `MXN -23888.64` |
| `60.00%` | `AdaptiveCodiPolicyV3` | `82.00%` | `18` | `OPEN` | `MXN 106481.12` | **`MXN 35536.32`** | `MXN 11647.68` |

**Lectura crítica de compromiso conservador (`[HECHO]`):**
- Bajo degradación moderada-severa (`25%`, `40%` y `60%` de falla bancaria en `PN`), el cortacircuitos de dos niveles abre temprano (`16`–`23` intentos `PN` frente a `54`–`71` en `StaticMobilePN`), conmuta hacia `PAYMENT_LINK`/`QR` y preserva hasta **`+MXN 35,536.32`** frente a `StaticMobilePN` al `60%` (`82.00%` vs `55.00%` de completado).
- Al **`15%`** de falla `PN` se observa el costo explícito del umbral conservador (`12%` en ticket alto / `d*` estrecho): el breaker abre tras `22` intentos (`OPEN`) y protege **`+MXN 29,631.52`** sobre `AlwaysQR`, pero cede **`-MXN 3,418.56`** frente a `StaticMobilePN` (`82.00%` vs `83.00%`), porque `15%` supera por poco el umbral `12%` y el respaldo en `mobile_inapp_webview` tiene menor tasa de completado que un `PN` exitoso. En operación real este umbral (`high_ticket_pn_circuit_breaker_threshold`) debe recalibrarse con datos del piloto de 8 bloques.

---

## 3. ROI de Liberación de Inventario (Opt 3) y Benchmark Simula V3

**`[HECHO]` / `[SUPUESTO]`** Ejecución reproducible post-V3 mediante:

```bash
uv run python -m shopify_codi.simula.benchmark --seed 20261214 --discovery-n 120 --holdout-n 60
```

### 3.1 Evaluación de TTL adaptativo de retención (`evaluate_inventory_hold_optimization`)

Sobre una cohorte *flash-sale* de `60` escenarios `QR` (`27` abandonos `bank_app_dropoff` y `33` pagadores legítimos con mezcla de cola pesada en `mobile_inapp_webview`, `mobile_browser` y `desktop_browser`), ejecutada sobre el circuito real `CheckoutService` + `ReconciliationService` + `moto` + `ShopifyAdminGraphQLClient` (`orderCancel(restock: true)`):

| Métrica Opt 3 | TTL Fijo (`900 s`) | TTL Adaptativo V3 (`300 / 540 / 900 s`) | Delta / Criterio |
| --- | ---: | ---: | --- |
| **SKU-minutos retenidos en abandonos (`27` órdenes)** | `405.00 min` | `211.00 min` | **`194.00 min` liberados (`47.90%`)** (meta `>= 35.0%`) |
| **Cancelaciones prematuras en pagadores legítimos (`33` órdenes)** | — | **`0/33` (`0.00%`)** | Meta `<= 5.0%` |
| **Órdenes abandonadas reabastecidas (`orderCancel(restock: true)`)** | — | **`27/27`** | `100%` restock verificado |

### 3.2 Resultados globales en `holdout` congelado (`12/12` metas `PASS`)

- **Doble Crítico Simula:** `Discovery` (`candidates=131`, `accepted=120`, `structural=0`, `semantic=11`); `Holdout` (`candidates=65`, `accepted=60`, `structural=0`, `semantic=5`).

| Política (`holdout`, `n=60`) | `Comp%` | `WebViewQR%` | `MobPN%` | `PNFail%` | `FbackRec%` | `DropP50` | `DropP95` | `AvgPoll` | `SubGrace0%` | `Safety` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `AlwaysQR+Fixed60s` | `75.00%` | `68.75%` | `N/A` | `0.00%` | `100.00%` | `29.0s` | `50.0s` | `2.373` | `100.00%` | `100%` |
| `StaticMobilePN+Fixed30s` | `80.77%` | `71.43%` | `90.00%` | `5.00%` | `100.00%` | `20.5s` | `26.6s` | `3.898` | `100.00%` | `100%` |
| `AdaptiveCodiPolicy` | **`80.77%`** | `71.43%` | `100.00%` | `10.00%` | `100.00%` | **`7.5s`** | **`12.0s`** | **`3.034`** | `100.00%` | `100%` |

- **Telemetría de 8 bloques (`AdaptiveCodiPolicy`, `n=60`):** `webhook_reliability = 77.55%`, `poll_recoveries = 11`; `PN` (`settled_n=12`, `P50=8.5s`, `P75=11.2s`, `P90=12.9s`, `P95=13.0s`), `QR` (`settled_n=37`, `P50=13.0s`, `P75=29.0s`, `P90=34.4s`, `P95=37.8s`).
- **Guardas regulatorias:** `Banxico Circular 2/2025` (`6,000 UDIs` / `MXN 52,000.00`, `n=12` en `MXN 52,765.00`–`70,679.00`): `AdaptiveCodiPolicy` enruta **`12/12` (`100.00%`)** a respaldo vs `0/12` en políticas estáticas. `CNBV MTU` (`1,500 UDIs` / `MXN 12,800.00`, `n=12` en `MXN 15,910.90`–`48,201.00`): `mxn_10k_valid_codi=True`, `codi_allowed=12/12`, `mtu_flagged=12/12`, `hard_cap_false_positives=0`.
- **Metas verificadas (`12/12 PASS`):** `completion_lift_vs_always_qr_ge_4pp` (`+5.77 pp`), `completion_ge_static_mobile_pn` (`+0.00 pp`), `dropped_webhook_p95_le_25s` (`12.0s`, `-38.00s` vs `AlwaysQR`), `avg_polls_strictly_lt_static_30s` (`3.034` vs `3.898`, `+0.8644` sondeos/orden ahorrados), `zero_double_credits`, `zero_false_mark_paid`, `invariant_pass_100pct`, `banxico_cap_enforced`, `mtu_advisory_non_blocking_verified`, `circuit_breaker_verified`, `pilot_telemetry_valid` e `inventory_hold_roi_verified`.

---

## 4. Postura Epistémica (`[HECHO]` vs `[SUPUESTO]` vs `[DESCONOCIDO]`)

| Categoría | Elementos clasificados | Alcance y límite de validez |
| --- | --- | --- |
| **`[HECHO]`** | Tarifas públicas de AWS (`HTTP API v2`, `Lambda arm64`, `DynamoDB`, `KMS`, `Scheduler`), tipo de cambio FIX Banxico (`19.9222`), comisiones públicas de comparadores PSP, topes regulatorios **Banxico Circular 2/2025** (`6,000 UDIs` / `5_200_000` centavos) y **CNBV MTU** (`1,500 UDIs` / `1_280_000` centavos), contratos HTTP de Pey OpenAPI `v2026-10-20` y GraphQL Shopify `2026-10`, ausencia de `ScriptTags`, síntesis CDK (`infra/stack.py`), aritmética `Decimal` de `d*` y TCO, y comportamiento determinista del código Python ejecutado sobre `moto` + `httpx.MockTransport` (`12/12 PASS`, `0` créditos dobles). | Verificable mediante lectura directa de código, fuentes primarias citadas en [`CUMPLIMIENTO_SHOPIFY_Y_PEY.md`](CUMPLIMIENTO_SHOPIFY_Y_PEY.md) y ejecución offline de `pytest`, `simula.benchmark` y `simula.sensitivity`. |
| **`[SUPUESTO]`** | Tasas de excepciones operativas (`6% -> 2% -> 1.5%`), horas de ingeniería (`2 h/tienda` V1 vs `8 h/plataforma` V2/V3), márgenes brutos (`25%`–`50%`), tasa de pérdida de webhooks (`2%`–`25%`), distribución de latencias *heavy-tail* de pago QR, probabilidades sintéticas de completado por superficie (`QR`/`PN`/`PAYMENT_LINK`) y tasas de falla bancaria `PN` (`5%`–`60%`). | Parámetros de modelado y simulación offline para probar estabilidad del conector y sensibilidad económica; **no** constituyen métricas medidas en comercios vivos. |
| **`[HIPÓTESIS]`** | En un piloto controlado de `30`–`60` días (`300`–`500` intentos) con el esquema de telemetría de 8 bloques, `AdaptiveCodiPolicy` V3 mantendrá la caída de conversión `d < d*` mientras preserva el inventario en ventanas de abandono. | Requiere falsación empírica en comercios reales autorizados antes de escalar. |
| **`[DESCONOCIDO]`** | Tarifas futuras del Anexo B y planes PRO/MAX de Pey tras vigencia promocional, SLA y límites `429` reales en producción de `api.pey.mx`, tasa real de abandono/completado de compradores mexicanos por superficie en Shopify y autorización expresa de Shopify para distribución multi-comercio. | Ninguno de estos puntos se infiere ni se simula como cierto; permanecen abiertos hasta validación contractual y piloto real. |
