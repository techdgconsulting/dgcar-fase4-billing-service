ALTER TABLE billing_pagamentos_simulados ADD COLUMN comando_id UUID UNIQUE;
ALTER TABLE billing_pagamentos_simulados ADD COLUMN correlation_id VARCHAR(128);
CREATE TABLE billing_inbox_comandos_pagamento (
 mensagem_id UUID PRIMARY KEY,
 conteudo JSONB NOT NULL
);
CREATE TABLE billing_outbox_resultado_pagamento (
 id UUID PRIMARY KEY,
 operacao_id UUID NOT NULL UNIQUE REFERENCES billing_pagamentos_simulados(operacao_id),
 criado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
 publicado_em TIMESTAMPTZ
);
