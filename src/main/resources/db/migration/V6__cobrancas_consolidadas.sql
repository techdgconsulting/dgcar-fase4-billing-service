CREATE TABLE billing_cobrancas_consolidadas (
 id UUID PRIMARY KEY, operacao_id UUID NOT NULL UNIQUE, os_id UUID NOT NULL, saga_id UUID NOT NULL,
 correlation_id VARCHAR(128) NOT NULL, conteudo JSONB NOT NULL,
 valor NUMERIC(18,2) CHECK(valor>=0), status VARCHAR(32) NOT NULL CHECK(status IN ('APURADA','DIVERGENCIA_APURACAO')),
 apuracao JSONB NOT NULL, criado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
 UNIQUE(os_id), CHECK ((status='APURADA' AND valor IS NOT NULL) OR (status='DIVERGENCIA_APURACAO' AND valor IS NULL))
);
CREATE TABLE billing_inbox_cobrancas_consolidadas (
 mensagem_id UUID PRIMARY KEY, conteudo JSONB NOT NULL, cobranca_id UUID REFERENCES billing_cobrancas_consolidadas(id)
);
