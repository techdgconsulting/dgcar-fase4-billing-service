CREATE TABLE billing_notificacoes_link (
    mensagem_id UUID PRIMARY KEY,
    link_id UUID NOT NULL REFERENCES billing_links_decisao(id),
    orcamento_id BIGINT NOT NULL REFERENCES billing_orcamentos(id),
    saga_id UUID NOT NULL,
    os_id UUID NOT NULL,
    correlation_id VARCHAR(128) NOT NULL,
    payload JSONB NOT NULL,
    criado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    publicado_em TIMESTAMPTZ,
    cancelado_em TIMESTAMPTZ,
    CHECK (publicado_em IS NULL OR cancelado_em IS NULL)
);
CREATE INDEX billing_notificacoes_link_pendentes_idx ON billing_notificacoes_link(criado_em,mensagem_id) WHERE publicado_em IS NULL AND cancelado_em IS NULL;
