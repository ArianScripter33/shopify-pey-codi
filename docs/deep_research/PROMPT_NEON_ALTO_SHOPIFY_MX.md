# Prompt de Investigación Externa · Gemini Deep Research (Modo Neon Alto)

## Instrucciones para el operador

1. Abrir **Google Chrome** con la sesión autorizada en **Gemini Deep Research** y seleccionar explícitamente el modo **Neon Alto**.
2. Adjuntar únicamente el archivo [`CONTEXT_PACKET_SHOPIFY_CODI.md`](CONTEXT_PACKET_SHOPIFY_CODI.md) como paquete de contexto inicial (no adjuntar archivos internos de TAVI ni notas históricas).
3. Copiar y pegar íntegro el bloque marcado debajo en **"Prompt listo para copiar"**.
4. Conservar la salida cruda y las citas verificadas antes de modificar cualquier parámetro en `src/shopify_codi/simula/` o decisión de producto. Si Neon Alto no está disponible en la sesión, no afirmar que se ejecutó.

---

## Prompt listo para copiar

```text
Eres un investigador técnico y analista de mercados de pagos en México bajo protocolo de FALSACIÓN PRIMERO (anti-sesgo de confirmación). Tu objetivo NO es validar ni defender la idea de un conector Shopify–CoDi vía Pey en AWS, sino someterla a prueba buscando activamente evidencia contraria, restricciones de plataforma, fricciones reales de usuario/comercio, costos ocultos y sustitutos superiores en México a diciembre de 2026.

Contexto adjunto: CONTEXT_PACKET_SHOPIFY_CODI.md. Úsalo únicamente para delimitar qué afirmaciones ya son HECHO, cuáles son ANTECEDENTE, cuáles son HIPÓTESIS/SUPUESTO y cuáles son DESCONOCIDO. No heredes conclusiones ni des por ciertos los parámetros sintéticos del simulador.

### Reglas epistemológicas y de formato obligatorias
1. Clasifica cada hallazgo explícitamente con una de estas cinco etiquetas:
   - [HECHO]: verificado en fuente primaria actual (regulador, documentación oficial, términos contractuales vigentes o dataset con licencia verificada).
   - [ANTECEDENTE]: hecho histórico o caso internacional (ej. Pix en Brasil, proyecciones 2019) que sirve de referencia pero NO es extrapolable directamente al mercado mexicano actual.
   - [HIPÓTESIS]: explicación o propuesta técnica falsable.
   - [SUPUESTO]: premisa provisional sin medición empírica directa.
   - [DESCONOCIDO]: dato que no cuenta con fuente primaria verificable; queda ESTRICTAMENTE PROHIBIDO inventar porcentajes, precios, cuotas o tamaños de mercado.
2. Cita SIEMPRE fuente primaria, URL exacta, fecha de publicación/consulta y alcance de cada cifra. Las notas de prensa sirven únicamente para detectar nombres o actores; no cierres conclusiones regulatorias ni técnicas con comunicados de prensa si existe documentación oficial (`shopify.dev`, `banxico.org.mx`, `inegi.org.mx`, `docs.pey.mx`, páginas oficiales de tarifas y términos).
3. Formato de moneda: NUNCA uses el símbolo de dólar antes de una cantidad monetaria. Escribe siempre `MXN` o `USD` (ejemplo: `MXN 60,000`, `MXN 350.00`, `USD 0.01`).

### Preguntas obligatorias de investigación (priorizando evidencia contraria)

#### Bloque A — Restricciones reales de Shopify en México (Custom App vs Payments Partner)
1. Verifica en documentación oficial de `shopify.dev` las restricciones vigentes a diciembre de 2026 para operar pagos en Shopify mediante una **Custom App** (flujo post-checkout con órdenes `pending` + `orderMarkAsPaid`, o `DraftOrder` + `draftOrderComplete` + `orderMarkAsPaid`) sin ser **Shopify Payments Partner** aprobado.
2. Busca evidencia concreta de fricción y rechazo:
   - Qué limitaciones imponen *Checkout Extensibility* y las páginas de *Thank You / Order Status* en planes Basic, Shopify, Advanced y Plus para mostrar instrucciones o sesiones externas de pago.
   - Qué pasa con el inventario reservado, correos automáticos de confirmación, reembolsos (`refunds`) y conciliación contable cuando una orden nace `pending` y se liquida minutos después mediante `orderMarkAsPaid`.
   - Por qué razones técnicas o de experiencia de compra un comercio mexicano prefiere instalar MercadoPago, Conekta, Openpay, Stripe, PayPal, Kueski Pay o cobrar SPEI manual por WhatsApp antes que mantener una Custom App post-checkout.

#### Bloque B — Fricción real de CoDi QR vs CoDi Push (PN) y alternativas en México
1. Busca datos primarios de Banxico (circulares vigentes, informes anuales de infraestructuras financieras, SIE CF882) y reportes verificables de banca comercial mexicana sobre tasas reales de uso, rechazo, límites de monto (ej. tope por operación CoDi) y fallos operativos de **CoDi QR** y **CoDi Push (Notificación Push / `PN`)**.
2. Busca evidencia contraria específica sobre UX móvil en México:
   - ¿Cuántos bancos mexicanos líderes soportan de forma confiable notificaciones push CoDi sin requerir enrolamiento previo oculto o permisos desactivados?
   - ¿Cuál es la fricción documentada en webviews móviles (Instagram/TikTok/Facebook) frente a botones/enlaces de pago SPEI con CLABE única por orden o pasarelas con 1-clic / tarjetas guardadas / OXXO Pay?
   - ¿Qué pasarelas o soluciones en México ya ofrecen SPEI automatizado o CoDi en Shopify (ej. Conekta, Openpay, STP/fintechs locales, MercadoPago) y qué tarifas reales publican hoy (comisión porcentual + fija en MXN + IVA)?

#### Bloque C — Costo operativo real de infraestructura AWS vs comisiones de sustitutos
1. Contrasta el costo mensual real (con precios públicos oficiales de AWS en `us-east-1` o `mx-central-1` si aplica) de operar la arquitectura serverless propuesta (`API Gateway REST`, 4 `AWS Lambda` Python 3.11, `DynamoDB PAY_PER_REQUEST` + PITR + 2 GSIs, `EventBridge` cada 1 minuto disparando `ReconciliationWorker`, `Secrets Manager` con 4 secretos, `CloudWatch Logs`) para tres volúmenes realistas de un comercio PyME en México: `100`, `1,000` y `10,000` órdenes/mes.
2. Señala explícitamente los costos ocultos que podrían hacer inviable el conector frente a un PSP tradicional: costo fijo mensual de `Secrets Manager` (4 secretos por comercio vs multitenant), invocaciones vacías de EventBridge cada minuto (`43,200` ejecuciones/mes por instalación aislada), costo de soporte humano para resolver órdenes en `NEEDS_REVIEW` (`OVERPAYMENT`, `LATE_PAYMENT_AFTER_EXPIRY`, `BANK_ACCOUNT_MISMATCH`) y mantenimiento ante cambios de versión de Shopify API.

#### Bloque D — Datasets públicos reales y esquemas candidatos para calibrar simulación (`Simula`)
1. Evalúa la idoneidad, licencia exacta, cobertura temporal y sesgos de:
   - *Brazilian E-Commerce Public Dataset by Olist*
   - *UCI Online Retail Dataset*
2. Busca si existen otros datasets públicos reproducibles (con URL verificable y licencia abierta explícita) sobre:
   - Comercio electrónico en México o América Latina con marcas de tiempo, tasas de cancelación, métodos de pago o división móvil vs escritorio.
   - Tiempos de liquidación o abandono en checkout móvil/QR/transferencia bancaria.
3. Si NO existe ningún dataset público representativo de e-commerce mexicano con CoDi, decláralo explícitamente como `[DESCONOCIDO]` y especifica qué telemetría mínima de un piloto real sería necesaria para calibrar los supuestos de `Simula` sin extrapolar datos extranjeros.

### Formato de entrega esperado
1. **Resumen ejecutivo falsacionista:** Los 5 riesgos o contraargumentos más fuertes que podrían invalidar la adopción comercial del conector aunque el código funcione al 100%.
2. **Matriz de hallazgos etiquetados (`[HECHO]`, `[ANTECEDENTE]`, `[HIPÓTESIS]`, `[SUPUESTO]`, `[DESCONOCIDO]`):** Con fuente primaria, URL, fecha y alcance.
3. **Comparativa económica verificada (`MXN` / `USD` sin símbolo de dólar):** AWS serverless aislado vs multitenant vs tarifas vigentes de PSPs mexicanos.
4. **Tabla de datasets públicos candidatos verificados:** Licencia, qué parámetro de `Simula` puede informar y qué NO debe extrapolarse.
5. **Recomendaciones técnicas de alto apalancamiento (ordenadas por ROI):** Qué cambiar en el conector o en la arquitectura AWS si se confirma alguno de los riesgos (ej. reducir costo fijo de EventBridge/Secrets Manager o añadir flujo SPEI CLABE por orden como respaldo).
```
