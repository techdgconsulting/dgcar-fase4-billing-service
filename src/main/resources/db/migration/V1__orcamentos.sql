CREATE TABLE billing_orcamentos (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    os_id UUID NOT NULL,
    saga_id UUID NOT NULL,
    versao INTEGER NOT NULL CHECK (versao > 0),
    status VARCHAR(20) NOT NULL CHECK (status IN ('AGUARDANDO_APROVACAO','APROVADO','RECUSADO')),
    correlation_id VARCHAR(255) NOT NULL,
    UNIQUE (os_id, versao)
);
CREATE TABLE billing_orcamento_itens (
    orcamento_id BIGINT NOT NULL REFERENCES billing_orcamentos(id),
    tipo VARCHAR(10) NOT NULL CHECK (tipo IN ('PECA','SERVICO')),
    referencia_id BIGINT NOT NULL CHECK (referencia_id > 0),
    descricao TEXT NOT NULL,
    quantidade INTEGER NOT NULL CHECK (quantidade > 0),
    preco_unitario NUMERIC(15,2) NOT NULL CHECK (preco_unitario >= 0),
    PRIMARY KEY (orcamento_id,tipo,referencia_id)
);
CREATE TABLE billing_decisoes (
    operacao_id UUID PRIMARY KEY,
    orcamento_id BIGINT NOT NULL REFERENCES billing_orcamentos(id),
    decisao VARCHAR(20) NOT NULL,
    registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE billing_outbox (
    id UUID PRIMARY KEY,
    orcamento_id BIGINT NOT NULL REFERENCES billing_orcamentos(id),
    tipo VARCHAR(40) NOT NULL,
    causation_id UUID NOT NULL,
    criado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    publicado_em TIMESTAMPTZ
);
