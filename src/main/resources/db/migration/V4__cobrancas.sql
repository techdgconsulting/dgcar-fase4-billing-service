CREATE TABLE billing_cobrancas (
 id UUID PRIMARY KEY,
 operacao_id UUID NOT NULL UNIQUE,
 orcamento_id BIGINT NOT NULL REFERENCES billing_orcamentos(id),
 orcamento_versao INTEGER NOT NULL CHECK(orcamento_versao>0),
 os_id UUID NOT NULL,
 saga_id UUID NOT NULL,
 correlation_id VARCHAR(128) NOT NULL,
 valor NUMERIC(18,2) CHECK(valor>=0),
 status VARCHAR(32) NOT NULL CHECK(status='AGUARDANDO_APURACAO'),
 criado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
 UNIQUE(os_id,orcamento_id,orcamento_versao)
);
CREATE TABLE billing_inbox_cobrancas (
 mensagem_id UUID PRIMARY KEY,
 conteudo JSONB NOT NULL,
 cobranca_id UUID REFERENCES billing_cobrancas(id)
);
