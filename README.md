# Billing Service

Responsável por orçamento e decisões de aprovação. A implementação inicial usa PostgreSQL próprio, itens com preço unitário fixado no orçamento, decisões idempotentes e outbox RabbitMQ. Consulte a ADR-109 em dgcar-fase4-docs.

Para compilar e testar, execute `mvn package` com Java 17, Maven e Docker. O processo publicador usa `BILLING_JDBC_URL`, `BILLING_DB_USER`, `BILLING_DB_PASSWORD` e `BILLING_RABBIT_URI`; opcionalmente `BILLING_IDLE_MS`, `BILLING_RETRY_MS`, `BILLING_RETRY_MAX_MS` e `BILLING_CONFIRM_MS`. Execute `java -jar target/billing-service-0.1.0-SNAPSHOT.jar` com PostgreSQL e RabbitMQ disponíveis.

Para construir a imagem local após gerar o JAR, execute `docker build -t dgcar/billing:local .`. Ela executa o serviço sem privilégios; não configura banco, mensageria ou APIs. O manifesto `k8s/deployment.yaml` prepara a API local em Kubernetes com Secrets `billing-conexoes` e `billing-chave-publica`; suas probes TCP não comprovam banco ou mensageria. A consulta de titularidade entre Billing e OS foi validada parcialmente no kind, conforme ADR-189. Pipeline, segurança de rede e transporte e implantação de produção permanecem pendentes. Consulte também a ADR-186.

Para endereçamento distribuído, `BILLING_OS_BASE_URL` define o destino do OS; `BILLING_HTTP_BIND` define a escuta da API e `BILLING_PAGAMENTOS_HTTP_BIND` a escuta das rotas de pagamento e webhook. Os binds aceitam `127.0.0.1` (padrão) ou `0.0.0.0`. `BILLING_EMULATOR_URL` aceita o endereço HTTP ou HTTPS configurado do emulador com caminho `/v1/payments`. São necessários controles de rede e transporte; veja ADR-010. As rotas de pagamento e webhook compartilham a mesma interface de escuta.

Para o experimento local, `k8s/pagamentos-service.yaml` cria o Service interno na porta 8085 e `deploy/pagamentos-patch.yaml` habilita o pagamento no Deployment após criação dos Secrets `payment-segredos` e `billing-pagamentos`. O Service também alcança a rota interna de solicitação e exige restrição de rede adequada. Consulte a ADR-190 para o teste e suas limitações.

Na execução local de `mvn test` em 12/12/2026, 22 testes passaram e dois testes optativos foram ignorados: `FluxoBillingOsCatalogTest` e `FluxoComplementarIntegracaoTest`. O JaCoCo registrou 429 de 461 linhas (93,06%) e 477 de 831 desvios (57,40%); o relatório local está em `target/site/jacoco/index.html`. A medição não comprova os testes ignorados.

Na mesma data, a suíte foi repetida com os dois fluxos optativos habilitados e os JARs locais de Billing, OS e Catalog: os 24 testes passaram, sem ignorados. O JaCoCo registrou 431 de 461 linhas (93,49%) e 481 de 831 desvios (57,88%). Os cenários preparam dados da Saga no banco de teste e têm os limites descritos na documentação compartilhada.

A consulta e decisão de orçamento possuem API experimental restrita a cliente autenticado, com validação de titularidade no OS. Habilite `BILLING_HTTP_LOCAL=true` e configure `BILLING_PUBLIC_KEY_FILE`, `BILLING_TOKEN_ISSUER`, `BILLING_TOKEN_AUDIENCE` e `BILLING_TOKEN_KEY_ID`; a porta é `BILLING_HTTP_PORT` (padrão 8084), e o OS usa `BILLING_OS_BASE_URL` quando informada ou a porta local `BILLING_OS_HTTP_PORT` (padrão 8080). O uso distribuído ainda requer controles de produção; consulte as ADRs 010 e 122 e `openapi/billing-service.yaml`.

A repetição idêntica de uma decisão autenticada retorna o resultado anterior; a reutilização conflitante da chave de idempotência retorna 409. Orçamentos novos vencem após 168 horas e uma nova aprovação vencida ou sem validade conhecida retorna 409. A migration V11 usa o evento de geração para calcular a validade anterior; registros sem esse evento exigem conciliação. A recusa após vencimento continua disponível. Após instalar o consumidor compatível no OS, `BILLING_SINALIZAR_VENCIMENTOS=true` habilita a emissão pela outbox; a Saga mantém a OS aguardando decisão operacional. Consulte a ADR-225.

A migration V15 e os endpoints `POST /api/orcamentos/decisoes-cliente/{token}/aprovar` e `POST /api/orcamentos/decisoes-cliente/{token}/recusar` implementam decisão sem login por token de uso único, conforme a ADR-226. `POST /v1/orcamentos/{orcamentoId}/link-decisao` permite a ATENDENTE ou GESTOR emitir o token; a V16 registra o operador. O prazo usa `BILLING_LINK_DECISAO_HORAS`, de 1 a 8760 horas, com padrão de 48. Com `BILLING_LINK_DECISAO_ORIGEM` configurada, o retorno inclui as URLs; a origem deve usar HTTPS, exceto HTTP em `127.0.0.1` para testes. Cada emissão substitui o token pendente anterior; a operação não é idempotente. O token é segredo, inclusive no caminho da URL, e exige proteção no transporte e nos registros de acesso. Assim como nos controllers da Fase 3, as operações de decisão exigem POST; uma abertura comum do link por GET não registra a decisão.

`POST /v1/orcamentos/{orcamentoId}/notificar-cliente`, para ATENDENTE ou GESTOR, consulta a OS e registra uma notificação com valor e ambos os links. A V17 grava a credencial e a intenção de envio na mesma transação; um publicador próprio encaminha o comando ao Notification. O 202 indica agendamento, não entrega de e-mail. Uma nova emissão cancela intenções ainda não publicadas e invalida o token anterior, mas não recolhe mensagens já publicadas. O corpo com os links e o token fica armazenado na outbox do Billing e no fluxo de notificações e exige proteção e retenção adequadas. A notificação genérica já criada pelo OS continua existindo separadamente. A integração real com OS, RabbitMQ, Notification e SMTP deve ser validada na AWS.

`GET /v1/orcamentos/notificacoes/{mensagemId}` permite a ATENDENTE ou GESTOR acompanhar a intenção de publicação no Billing, sem retornar links ou token. `PUBLICADA` confirma somente a publicação no broker; não representa entrega de e-mail. Consulte a ADR-226.

`GET /v1/orcamentos/notificacoes/{mensagemId}/entrega` consulta o estado de envio no Notification, mediante `BILLING_NOTIFICATION_BASE_URL` e `BILLING_NOTIFICATION_TOKEN`, fornecidos juntos. A ausência no Notification não comprova que o e-mail não foi enviado; indisponibilidade ou configuração ausente retorna 503. Serviço, segredo, transporte e rede ainda dependem da configuração e validação na AWS. Consulte a ADR-229.

`POST /v1/orcamentos/{orcamentoId}/decisao-operacional` permite a ATENDENTE ou GESTOR registrar aprovação ou recusa informada pelo cliente, com versão do orçamento e chave de idempotência. A migration V18 registra o operador; sua aplicação deve anteceder a implantação desta versão do Billing. A decisão e a publicação são assíncronas entre serviços. Consulte a ADR-227.

ATENDENTE e GESTOR podem consultar o orçamento, seus itens e o total da versão em `GET /v1/orcamentos/{orcamentoId}`. Para CLIENTE, essa consulta continua condicionada à titularidade verificada no OS Service. O total de uma versão não representa necessariamente a cobrança consolidada.

`GET /v1/ordens/{osId}/orcamentos` lista versões e totais de orçamento da OS, com até 100 registros por página. CLIENTE precisa ser titular; ATENDENTE e GESTOR consultam diretamente. O total de cada versão não representa necessariamente a cobrança consolidada. Consulte a ADR-228.

A migration V13 permite ao publicador persistir o corpo dos eventos de orçamento antes do envio. Retentativas usam o mesmo texto e identificador, inclusive após falha de publicação. Eventos já publicados antes dessa versão permanecem sem cópia comprovada; a migration não os reconstrói. Para evitar publicação pelo código anterior sem persistir o corpo, a implantação deve interromper os publicadores antigos antes de ativar os novos.

Com a V14, ATENDENTE ou GESTOR agenda a republicação de um evento `OrcamentoGerado` publicado e preservado em `POST /v1/orcamentos/eventos/{eventoId}/republicacao`, informando `Idempotency-Key` UUID e JSON com `motivo`. O 202 representa agendamento, não entrega; o publicador usa o conteúdo e o identificador originais e marca a solicitação após confirmação do broker. A mesma operação e dados retornam 200; outra solicitação simultaneamente pendente retorna 409. O processamento de eventos novos tem prioridade, podendo atrasar a republicação. Os mesmos perfis consultam operador, motivo e situação em `GET /v1/orcamentos/republicacoes/{operacaoId}` usando a chave da solicitação. `PUBLICADA` não comprova recebimento ou processamento pelo OS. Gerações sem cópia preservada exigem análise operacional.

ATENDENTE ou GESTOR consulta `GET /v1/orcamentos/pendencias-validade` para localizar orçamentos ainda aguardando aprovação que estejam vencidos ou sem data confiável. A paginação usa `aposId` e `limite` de até 100; quando `haMais` for verdadeiro, informe o último identificador recebido. A consulta não altera o estado da OS nem garante snapshot entre páginas.

A integração de pagamento usa o serviço emulador aprovado para o projeto; os limites e os passos de execução local estão descritos abaixo.

O consumidor recebe `SolicitarOrcamento` v2 com deduplica??o persistente por opera??o; consulte a ADR-110. O pre?o ? uma fotografia recebida do diagn?stico e sua origem e autoriza??o ainda precisam ser validadas no fluxo completo.
# Preparação da cobrança

O Billing recebe a solicitação da Saga e apura a cobrança usando os preços do orçamento aprovado e as peças utilizadas, conforme ADR-126. O contrato anterior permanece em `AGUARDANDO_APURACAO`. Esse fluxo de conclusão representa a execução integral dos serviços aprovados; a decisão financeira para cancelamento após execução parcial segue a ADR-155.

O contrato v3 consolida múltiplos orçamentos aprovados e preserva os preços de cada um, conforme ADR-131. O retorno da apuração ao OS usa outbox conforme ADR-132. A recuperação de divergências exige reconciliação operacional.

O contrato `SolicitarCobranca` v4 registra a cobrança decorrente de uma decisão financeira de cancelamento, pelo valor informado pelo responsável. O Billing deduplica a operação e publica o resultado da apuração para a Saga do OS. A dispensa e outros tratamentos são registrados no OS, conforme ADR-155.

A consulta local autenticada `GET /v1/ordens/{osId}/cobrancas`, disponível para ATENDENTE e GESTOR, apresenta cobranças e tentativas registradas no Billing para apoiar a conciliação. Uma lista vazia não descarta comandos em trânsito; a consulta não altera o estado financeiro. Consulte a ADR-157.

O contrato individual v2 também publica resultado e a migração recupera intenções anteriores com uma única origem verificável, conforme ADR-133. Casos ambíguos dependem de reconciliação operacional.

# Pagamento simulado local

Na validação local de 17/12/2026, `mvn -B -ntp clean package` concluiu com 28 testes declarados, dois ignorados e cobertura JaCoCo de 473/520 linhas (90,96%). As probes habilitadas por `BILLING_HEALTH_ENABLED=true` foram testadas no kind com indisponibilidade do banco, conforme ADR-199. Os testes ignorados não são cenários comprovados nesta execução.

O Billing possui integração experimental, desabilitada por padrão, com `dgcar-fase4-payment-emulator`. Configure `BILLING_PAGAMENTOS_SIMULADOS_LOCAL=true`, `BILLING_PAGAMENTOS_HTTP_PORT` (padrão 8085), `BILLING_PAGAMENTOS_TOKEN`, `BILLING_WEBHOOK_SECRET`, `BILLING_EMULATOR_URL` (por exemplo, `http://127.0.0.1:8090/v1/payments`) e `BILLING_EMULATOR_TOKEN`. Os três segredos devem ter pelo menos 32 caracteres. O token e o segredo do emulador devem coincidir, respectivamente, com `PAYMENT_API_TOKEN` e `PAYMENT_WEBHOOK_SECRET`; o webhook do emulador aponta para `http://127.0.0.1:8085/interno/v1/webhooks/pagamentos`.

O fluxo orquestrado começa no OS, que envia `SolicitarPagamento` por RabbitMQ. O Billing valida a cobrança e o evento de origem, registra a tentativa e publica o resultado confirmado pelo webhook por meio de outbox, conforme ADR-135. A cobrança deve estar apurada, ter valor positivo e respeitar o limite de 999999999999.99. O webhook é autenticado e deduplicado antes de alterar o estado local.

O método informado pelo OS é preservado na tentativa e aparece na consulta operacional da cobrança. A migration V20 deve ser aplicada antes de receber comandos com método; o emulador não executa operações específicas do meio informado. Consulte a ADR-239.

A API experimental `POST /interno/v1/pagamentos`, autenticada por `BILLING_PAGAMENTOS_TOKEN`, continua disponível para teste isolado. Tentativas iniciadas diretamente por essa API não possuem comando da Saga e não geram resultado para o OS; não devem ser usadas para concluir ordens. A API é apenas local e não substitui autenticação e autorização de produção.

O teste `FluxoPagamentoEmuladorTest` usa PostgreSQL com Testcontainers e inicia o emulador real. Requer Docker, Python e o repositório irmão `dgcar-fase4-payment-emulator`; alternativamente, `PAYMENT_EMULATOR_SCRIPT` aponta para `emulator.py` e `PAYMENT_PYTHON` escolhe o executável Python. Se o arquivo do emulador não estiver disponível, o teste é ignorado. Execute `mvn test -Dtest=FluxoPagamentoEmuladorTest`. O teste prepara a cobrança diretamente no banco e não valida a Saga completa.

