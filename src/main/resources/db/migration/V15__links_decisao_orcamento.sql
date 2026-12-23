CREATE TABLE billing_links_decisao (
    id UUID PRIMARY KEY,
    orcamento_id BIGINT NOT NULL REFERENCES billing_orcamentos(id),
    token_hash CHAR(64) NOT NULL UNIQUE CHECK (token_hash ~ '^[0-9a-f]{64}$'),
    criado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    expira_em TIMESTAMPTZ NOT NULL,
    status VARCHAR(12) NOT NULL DEFAULT 'PENDENTE' CHECK (status IN ('PENDENTE','SUBSTITUIDO','UTILIZADO')),
    utilizado_em TIMESTAMPTZ,
    CHECK (expira_em > criado_em),
    CHECK ((status = 'UTILIZADO') = (utilizado_em IS NOT NULL))
);
CREATE UNIQUE INDEX billing_link_pendente_por_orcamento ON billing_links_decisao(orcamento_id) WHERE status='PENDENTE';
