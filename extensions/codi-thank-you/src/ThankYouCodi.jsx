import '@shopify/ui-extensions/preact';
import {render} from 'preact';
import {useCallback, useEffect, useState} from 'preact/hooks';

function formatMxn(centavos) {
  const numeric = Number(centavos || 0) / 100;
  return `MXN ${numeric.toFixed(2)}`;
}

function extractNumericOrderId(rawId) {
  if (!rawId) return '';
  const text = String(rawId).trim();
  const marker = 'gid://shopify/Order/';
  if (text.startsWith(marker)) {
    return text.slice(marker.length).split('?')[0];
  }
  return text;
}

function getLookupIdentity() {
  const api = globalThis?.shopify || {};
  const shop = api.shop;
  return {
    initialOrderToken: (api.checkoutToken?.value || '').trim(),
    shopifyOrderId:
      extractNumericOrderId(api.order?.value?.id) ||
      extractNumericOrderId(api.orderConfirmation?.value?.order?.id),
    shopDomain: (shop?.myshopifyDomain || shop?.domain || '').trim().toLowerCase(),
  };
}

async function postIssueAttempt(apiBaseUrl, orderToken, channelOverride, phoneNumber) {
  const body = {};
  if (channelOverride) {
    body.channel_override = channelOverride;
  }
  if (channelOverride === 'PN' && phoneNumber) {
    body.phone_number = phoneNumber;
  }
  const res = await fetch(
    `${apiBaseUrl}/checkout/session/${encodeURIComponent(orderToken)}/issue`,
    {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(body),
    },
  );
  const data = await res.json();
  return {ok: res.ok, data};
}

export default async function extension() {
  render(<ThankYouCodi />, document.body);
}

function ThankYouCodi() {
  const api = globalThis?.shopify || {};
  const apiBaseUrl = String(api.settings?.value?.connector_api_base_url || '').replace(/\/+$/, '');
  const {initialOrderToken, shopifyOrderId, shopDomain} = getLookupIdentity();

  const [session, setSession] = useState(null);
  const [speiFallback, setSpeiFallback] = useState(null);
  const [phoneInput, setPhoneInput] = useState('');
  const [loading, setLoading] = useState(true);
  const [submitting, setSubmitting] = useState(false);
  const [errorMsg, setErrorMsg] = useState('');

  const fetchSession = useCallback(async () => {
    if (!apiBaseUrl) {
      setErrorMsg('Configura connector_api_base_url en los ajustes de la extension.');
      setLoading(false);
      return null;
    }

    try {
      let loaded = null;
      if (initialOrderToken) {
        const res = await fetch(
          `${apiBaseUrl}/checkout/session/${encodeURIComponent(initialOrderToken)}`,
        );
        if (res.ok) {
          loaded = await res.json();
        }
      }

      if (!loaded && shopifyOrderId && shopDomain) {
        const shopifyApi = globalThis?.shopify || {};
        if (typeof shopifyApi.sessionToken?.get !== 'function') {
          setErrorMsg('No se pudo verificar la sesion de Shopify para consultar este pedido.');
          return null;
        }
        const token = await shopifyApi.sessionToken.get();
        if (!token) {
          setErrorMsg('No se pudo obtener el token de sesion de Shopify para consultar este pedido.');
          return null;
        }
        const url = `${apiBaseUrl}/checkout/session/by-order/${encodeURIComponent(shopifyOrderId)}?shop_domain=${encodeURIComponent(shopDomain)}`;
        const res = await fetch(url, {
          headers: {Authorization: 'Bearer ' + token},
        });
        if (res.ok) {
          loaded = await res.json();
        } else if (res.status === 401 || res.status === 403) {
          setErrorMsg('Sesion de Shopify no autorizada para consultar este pedido.');
          return null;
        }
      }

      if (!loaded) {
        setErrorMsg('No se encontro una sesion CoDi activa para este pedido.');
        return null;
      }

      setSession(loaded);
      setSpeiFallback(loaded.spei_fallback || null);
      setErrorMsg('');
      return loaded;
    } catch (_err) {
      setErrorMsg('Error de red al consultar el estado de pago CoDi.');
      return null;
    } finally {
      setLoading(false);
    }
  }, [apiBaseUrl, initialOrderToken, shopifyOrderId, shopDomain]);

  const applyIssueResult = useCallback((orderToken, data) => {
    if (data.spei_fallback) {
      setSpeiFallback(data.spei_fallback);
    } else if (!data.exceeds_codi_cap) {
      setSpeiFallback(null);
    }
    setSession((prev) => ({
      ...(prev || {}),
      order_token: data.order_token || orderToken,
      status: data.status || prev?.status,
      exceeds_codi_cap: Boolean(data.exceeds_codi_cap),
      codi_cap_centavos: data.codi_cap_centavos ?? prev?.codi_cap_centavos,
      exceeds_mtu_advisory: Boolean(data.exceeds_mtu_advisory),
      mtu_advisory_centavos: data.mtu_advisory_centavos ?? prev?.mtu_advisory_centavos,
      advisory_fallback_rail: data.advisory_fallback_rail ?? null,
      fallback_rail: data.fallback_rail ?? null,
      spei_advisory: data.spei_advisory ?? null,
      active_attempt: data.attempt || null,
    }));
  }, []);

  const issueAttempt = useCallback(
    async (orderToken, channelOverride) => {
      if (!apiBaseUrl || !orderToken) return;
      setSubmitting(true);
      setErrorMsg('');
      try {
        const {ok, data} = await postIssueAttempt(
          apiBaseUrl,
          orderToken,
          channelOverride,
          phoneInput.trim(),
        );
        if (!ok) {
          setErrorMsg(data.message || 'No fue posible generar la solicitud CoDi.');
          return;
        }
        applyIssueResult(orderToken, data);
      } catch (_err) {
        setErrorMsg('Error de red al contactar el conector CoDi.');
      } finally {
        setSubmitting(false);
      }
    },
    [apiBaseUrl, phoneInput, applyIssueResult],
  );

  useEffect(() => {
    let active = true;
    (async () => {
      const loaded = await fetchSession();
      if (!active || !loaded) return;
      const terminal = ['PAID', 'CANCELLED', 'EXPIRED', 'NEEDS_REVIEW'].includes(loaded.status);
      if (
        !terminal &&
        !loaded.active_attempt &&
        !loaded.exceeds_codi_cap &&
        loaded.fallback_rail !== 'SPEI_CLABE' &&
        apiBaseUrl
      ) {
        try {
          const {ok, data} = await postIssueAttempt(apiBaseUrl, loaded.order_token, null, '');
          if (active && ok) {
            applyIssueResult(loaded.order_token, data);
          }
        } catch (_err) {
          if (active) {
            setErrorMsg('Error de red al iniciar el intento de pago CoDi.');
          }
        }
      }
    })();
    return () => {
      active = false;
    };
  }, [apiBaseUrl, fetchSession, applyIssueResult]);

  useEffect(() => {
    if (!apiBaseUrl || !session?.order_token) return undefined;
    if (['PAID', 'CANCELLED', 'EXPIRED', 'NEEDS_REVIEW'].includes(session.status)) {
      return undefined;
    }

    const intervalId = setInterval(async () => {
      try {
        const res = await fetch(
          `${apiBaseUrl}/checkout/session/${encodeURIComponent(session.order_token)}/status`,
        );
        if (!res.ok) return;
        const statusData = await res.json();
        if (!statusData.exceeds_codi_cap) {
          setSpeiFallback(null);
        } else if (statusData.spei_fallback) {
          setSpeiFallback(statusData.spei_fallback);
        }
        setSession((prev) =>
          prev
            ? {
                ...prev,
                status: statusData.status,
                paid_amount_centavos: statusData.paid_amount_centavos,
                remaining_amount_centavos: statusData.remaining_amount_centavos,
                exceeds_codi_cap:
                  statusData.exceeds_codi_cap !== undefined
                    ? Boolean(statusData.exceeds_codi_cap)
                    : prev.exceeds_codi_cap,
                codi_cap_centavos: statusData.codi_cap_centavos ?? prev.codi_cap_centavos,
                exceeds_mtu_advisory:
                  statusData.exceeds_mtu_advisory !== undefined
                    ? Boolean(statusData.exceeds_mtu_advisory)
                    : prev.exceeds_mtu_advisory,
                mtu_advisory_centavos:
                  statusData.mtu_advisory_centavos ?? prev.mtu_advisory_centavos,
                advisory_fallback_rail:
                  statusData.advisory_fallback_rail !== undefined
                    ? statusData.advisory_fallback_rail
                    : prev.advisory_fallback_rail,
                fallback_rail:
                  statusData.fallback_rail !== undefined ? statusData.fallback_rail : null,
                spei_advisory:
                  statusData.spei_advisory !== undefined ? statusData.spei_advisory : null,
                active_attempt: statusData.active_attempt,
              }
            : prev,
        );
      } catch (_err) {
        // Siguiente tick de sondeo reintenta en silencio.
      }
    }, 5000);

    return () => clearInterval(intervalId);
  }, [apiBaseUrl, session?.order_token, session?.status]);

  if (loading) {
    return (
      <s-box padding="base" border="base" borderRadius="base">
        <s-text>Cargando instrucciones de pago CoDi...</s-text>
      </s-box>
    );
  }

  if (!session) {
    return (
      <s-banner tone="info">
        <s-text>{errorMsg || 'Pedido sin sesion CoDi pendiente.'}</s-text>
      </s-banner>
    );
  }

  if (session.status === 'PAID') {
    return (
      <s-banner tone="success" heading="Pago CoDi confirmado">
        <s-text>
          Recibimos {formatMxn(session.paid_amount_centavos)} para el pedido {session.order_name}.
        </s-text>
      </s-banner>
    );
  }

  if (session.status === 'EXPIRED' || session.status === 'CANCELLED') {
    return (
      <s-banner tone="warning" heading="Solicitud CoDi cerrada">
        <s-text>
          El pedido {session.order_name} se encuentra en estado {session.status}.
        </s-text>
      </s-banner>
    );
  }

  const attempt = session.active_attempt;

  return (
    <s-box padding="base" border="base" borderRadius="base">
      <s-stack direction="block" gap="base">
        <s-heading>Pago directo con CoDi (Pey) — {session.order_name}</s-heading>
        <s-text>
          Monto pendiente: {formatMxn(session.remaining_amount_centavos ?? session.expected_amount_centavos)}
        </s-text>

        {errorMsg ? (
          <s-banner tone="critical">
            <s-text>{errorMsg}</s-text>
          </s-banner>
        ) : null}

        {session.exceeds_codi_cap ? (
          <s-banner tone="info">
            <s-text>
              El monto supera el limite regulatorio CoDi de Banxico Circular 2/2025 (6,000 UDIs, aprox. {formatMxn(session.codi_cap_centavos || 5200000)}). Usa el enlace de pago o transferencia SPEI.
            </s-text>
          </s-banner>
        ) : null}

        {!session.exceeds_codi_cap && session.exceeds_mtu_advisory ? (
          <s-banner tone="info">
            <s-stack direction="block" gap="small">
              <s-text>
                Aviso CNBV (MTU): este pedido supera el limite transaccional por defecto de 1,500 UDIs (aprox. {formatMxn(session.mtu_advisory_centavos || 1280000)}; cuentas digitales basicas Nivel 1 tienen tope mensual de 750 UDIs). Puedes pagar con CoDi ajustando tu MTU en tu app bancaria o usar un riel alternativo si tu banco lo rechaza.
              </s-text>
              {session.advisory_fallback_rail === 'PAYMENT_LINK' && !attempt?.payment_link_url ? (
                <s-button
                  variant="secondary"
                  disabled={submitting}
                  onClick={() => issueAttempt(session.order_token, 'PAYMENT_LINK')}
                >
                  Generar enlace de pago alternativo
                </s-button>
              ) : null}
            </s-stack>
          </s-banner>
        ) : null}

        {attempt?.qr_string ? (
          <s-stack direction="block" gap="small">
            <s-qr-code content={attempt.qr_string} size="large" />
            <s-text>Escanea este codigo QR desde tu app bancaria CoDi.</s-text>
          </s-stack>
        ) : null}

        {attempt?.payment_link_url ? (
          <s-stack direction="block" gap="small">
            <s-link href={attempt.payment_link_url}>Abrir enlace de pago Pey</s-link>
          </s-stack>
        ) : null}

        {session.exceeds_codi_cap && speiFallback ? (
          <s-box padding="small" border="base" borderRadius="base">
            <s-stack direction="block" gap="small">
              <s-text>Transferencia SPEI alternativa</s-text>
              <s-text>CLABE: {speiFallback.clabe}</s-text>
              <s-text>Concepto: {speiFallback.concept}</s-text>
              <s-text>Monto exacto: {formatMxn(speiFallback.amount_centavos)}</s-text>
            </s-stack>
          </s-box>
        ) : null}

        {!session.exceeds_codi_cap && session.exceeds_mtu_advisory && session.spei_advisory ? (
          <s-box padding="small" border="base" borderRadius="base">
            <s-stack direction="block" gap="small">
              <s-text>Transferencia SPEI alternativa (si tu banco rechaza por MTU)</s-text>
              <s-text>CLABE: {session.spei_advisory.clabe}</s-text>
              <s-text>Concepto: {session.spei_advisory.concept}</s-text>
              <s-text>Monto exacto: {formatMxn(session.spei_advisory.amount_centavos)}</s-text>
            </s-stack>
          </s-box>
        ) : null}

        {!session.exceeds_codi_cap ? (
          <s-stack direction="block" gap="small">
            <s-text-field
              label="Celular MX (10 digitos) para CoDi Push opcional"
              value={phoneInput}
              onInput={(e) => setPhoneInput(e.target?.value || '')}
            />
            <s-stack direction="inline" gap="small">
              <s-button
                disabled={submitting || phoneInput.trim().length < 10}
                onClick={() => issueAttempt(session.order_token, 'PN')}
              >
                Enviar cobro CoDi Push
              </s-button>
              <s-button
                variant="secondary"
                disabled={submitting}
                onClick={() => issueAttempt(session.order_token, 'QR')}
              >
                Generar QR CoDi
              </s-button>
            </s-stack>
          </s-stack>
        ) : null}
      </s-stack>
    </s-box>
  );
}
