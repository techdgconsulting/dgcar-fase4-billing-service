CREATE TABLE billing_vencimentos_orcamento (
    orcamento_id BIGINT PRIMARY KEY REFERENCES billing_orcamentos(id),
    evento_id UUID NOT NULL UNIQUE REFERENCES billing_outbox(id),
    registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
