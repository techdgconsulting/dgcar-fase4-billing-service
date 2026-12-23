CREATE TABLE billing_pagamentos_simulados (
 operacao_id UUID PRIMARY KEY,
 cobranca_id UUID NOT NULL,
 os_id UUID NOT NULL,
 saga_id UUID NOT NULL,
 valor NUMERIC(18,2) NOT NULL CHECK (valor > 0),
 resultado_simulado VARCHAR(8) NOT NULL CHECK (resultado_simulado IN ('approved','rejected')),
 status VARCHAR(12) NOT NULL CHECK (status IN ('PENDENTE','APROVADO','RECUSADO')),
 provedor_id UUID,
 enviado_em TIMESTAMPTZ,
 criado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX billing_pagamento_ativo_por_cobranca ON billing_pagamentos_simulados(cobranca_id)
 WHERE status IN ('PENDENTE','APROVADO');
CREATE TABLE billing_inbox_pagamentos_simulados (
 evento_id UUID PRIMARY KEY,
 operacao_id UUID NOT NULL REFERENCES billing_pagamentos_simulados(operacao_id),
 conteudo JSONB NOT NULL,
 recebido_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
