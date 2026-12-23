ALTER TABLE billing_pagamentos_simulados ADD COLUMN metodo_pagamento VARCHAR(20)
 CHECK (metodo_pagamento IN ('DINHEIRO','CARTAO_CREDITO','CARTAO_DEBITO','PIX','BOLETO'));
