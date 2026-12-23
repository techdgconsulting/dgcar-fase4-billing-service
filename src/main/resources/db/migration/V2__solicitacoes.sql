CREATE TABLE billing_solicitacoes (
    operacao_id UUID PRIMARY KEY,
    conteudo JSONB NOT NULL,
    orcamento_id BIGINT REFERENCES billing_orcamentos(id),
    registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
