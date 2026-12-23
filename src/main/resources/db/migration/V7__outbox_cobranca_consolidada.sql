CREATE TABLE billing_outbox_cobranca_consolidada (
 id UUID PRIMARY KEY,
 cobranca_id UUID NOT NULL UNIQUE REFERENCES billing_cobrancas_consolidadas(id),
 causation_id UUID NOT NULL REFERENCES billing_inbox_cobrancas_consolidadas(mensagem_id),
 criado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
 publicado_em TIMESTAMPTZ
);
