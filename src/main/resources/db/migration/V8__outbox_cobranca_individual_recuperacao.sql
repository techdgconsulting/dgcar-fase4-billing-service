CREATE TABLE billing_outbox_cobranca_individual (
 id UUID PRIMARY KEY,
 cobranca_id UUID NOT NULL UNIQUE REFERENCES billing_cobrancas(id),
 causation_id UUID NOT NULL REFERENCES billing_inbox_cobrancas(mensagem_id),
 criado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
 publicado_em TIMESTAMPTZ
);

-- Recupera somente quando há exatamente uma mensagem de origem verificável.
INSERT INTO billing_outbox_cobranca_individual(id,cobranca_id,causation_id)
SELECT gen_random_uuid(),x.id,min(i.mensagem_id::text)::uuid
FROM billing_cobrancas x JOIN billing_inbox_cobrancas i ON i.cobranca_id=x.id
WHERE x.status IN ('APURADA','DIVERGENCIA_APURACAO') AND i.conteudo->>'version'='2'
  AND i.conteudo->>'osId'=x.os_id::text AND i.conteudo->>'sagaId'=x.saga_id::text
  AND i.conteudo->>'messageId'=i.mensagem_id::text AND i.conteudo->>'correlationId'=x.correlation_id
  AND i.conteudo->'payload'->>'operationId'=x.operacao_id::text
  AND i.conteudo->'payload'->>'orcamentoId'=x.orcamento_id::text
  AND i.conteudo->'payload'->>'orcamentoVersao'=x.orcamento_versao::text
  AND (SELECT count(*) FROM billing_inbox_cobrancas z WHERE z.cobranca_id=x.id)=1
GROUP BY x.id HAVING count(*)=1;

INSERT INTO billing_outbox_cobranca_consolidada(id,cobranca_id,causation_id)
SELECT gen_random_uuid(),x.id,min(i.mensagem_id::text)::uuid
FROM billing_cobrancas_consolidadas x JOIN billing_inbox_cobrancas_consolidadas i ON i.cobranca_id=x.id
WHERE NOT EXISTS(SELECT 1 FROM billing_outbox_cobranca_consolidada b WHERE b.cobranca_id=x.id)
  AND i.conteudo->>'version'='3' AND i.conteudo->>'osId'=x.os_id::text AND i.conteudo->>'sagaId'=x.saga_id::text
  AND i.conteudo->>'messageId'=i.mensagem_id::text AND i.conteudo->>'correlationId'=x.correlation_id
  AND i.conteudo->'payload'->>'operationId'=x.operacao_id::text
  AND i.conteudo->'payload'=x.conteudo
  AND (SELECT count(*) FROM billing_inbox_cobrancas_consolidadas z WHERE z.cobranca_id=x.id)=1
GROUP BY x.id HAVING count(*)=1;
