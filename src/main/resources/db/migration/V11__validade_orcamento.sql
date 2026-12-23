ALTER TABLE billing_orcamentos ADD COLUMN validade_em TIMESTAMPTZ;

UPDATE billing_orcamentos o
SET validade_em = geracao.criado_em + INTERVAL '168 hours'
FROM (
    SELECT orcamento_id, MIN(criado_em) AS criado_em
    FROM billing_outbox
    WHERE tipo = 'OrcamentoGerado'
    GROUP BY orcamento_id
) geracao
WHERE geracao.orcamento_id = o.id;

ALTER TABLE billing_orcamentos
    ALTER COLUMN validade_em SET DEFAULT (CURRENT_TIMESTAMP + INTERVAL '168 hours');
