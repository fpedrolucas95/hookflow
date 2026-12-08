# Historical reference (RC2 and earlier)

This document is retained for reference only. It is not current installation or validation guidance. See the root README for RC3.

# HookFlow v0.8.0 — Delivery Protocol

Release de desenvolvimento, ainda não homologada. Rust/Axum/Tokio/SQLite, frontend embarcado, processo único. **Use um banco novo.** Não há migração ou compatibilidade com versões anteriores.

## Executar

Em Linux com Rust estável e Cargo:

```sh
cargo test
cargo build --release
python3 -m unittest discover -s tests -p '*_test.py'
python3 tests/smoke.py
cp hookflow.example.toml hookflow.toml
export HOOKFLOW_ADMIN_TOKEN="$(openssl rand -hex 32)"
export HOOKFLOW_PERSONAL_SECRET="$(openssl rand -hex 32)"
./target/release/hookflow hookflow.toml
```

Abra http://127.0.0.1:8080 e informe o token administrativo. Configure um receptor autorizado; o exemplo pressupõe um receptor local na porta 9090. Para instalação permanente, `sudo ./deploy/install.sh` após compilar; revise `/etc/hookflow/hookflow.toml` e o arquivo de ambiente do serviço, então `sudo systemctl enable --now hookflow`. O instalador preserva arquivos de configuração existentes. Não compile no UniTV se puder compilar em outro Linux ARM64 compatível com a glibc do alvo. `journalctl -u hookflow -f` mostra logs.

## Semântica de entrega

- **Retry**: mesma entrega, mesmo payload e identificador; nova assinatura com timestamp atualizado. At-least-once, não exactly-once.
- **Redelivery**: POST `/admin/deliveries/{id}/redeliver` cria novo ID, vinculado à entrega anterior por `parent_delivery_id`; copia snapshot de destino e payload transformado, quando houver. Apenas estados delivered/dead são elegíveis. A entrega anterior permanece intacta. Quotas são verificadas na transação. A operação não é idempotente: repetir a solicitação cria outra entrega, se houver capacidade.
- **Reprocessamento**: POST `/admin/inbox/{id}/reprocess` reavalia evento *failed* pela configuração atual. Reprocessamento de eventos já processados não está implementado.
- POST `/admin/deliveries/{id}/retry-now`: antecipa apenas uma entrega pendente, sem resetar o contador.
- O endpoint antigo `/replay` foi removido.
- Destinos agora podem ser alterados ou removidos na configuração ativa. Entregas anteriores e eventos já capturados mantêm o snapshot original. O envio continua sujeito à política de saída atual e disponibilidade do segredo. A revisão é registrada na entrega; circuit breaker, pausa e quotas continuam agrupados pelo nome lógico do destino, não por revisão. Pausar um nome também pausa suas versões antigas.
- O vínculo de redelivery é um identificador histórico, não uma FK; descarte explícito ou retenção podem remover o ancestral. Redelivery não elimina a entrega morta original; use descarte auditado se desejado.

## Standard Webhooks (assinatura simétrica v1)

Referência: https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md

Configure `signing_env` no destino, apontando para uma variável de ambiente autorizada para a origem HTTP. A chave é `whsec_` + base64 padrão de 24 a 64 bytes. Exemplo de geração (32 bytes):

```sh
export AGENT_SIGNING_KEY="whsec_$(openssl rand -base64 32)"
```

```toml
[destinations.agent]
url = "https://agents.example.com/events"
max_attempts = 8
signing_env = "AGENT_SIGNING_KEY"
```

O valor deve ser compartilhado com o consumidor por canal seguro. Credenciais bearer e de assinatura devem usar referências distintas, separadas também de tokens administrativos e de origem. A política autoriza referências por origem, não seus valores no navegador. Segredos são resolvidos no envio; a rotação do valor de uma variável também afeta entregas antigas. Não há cofre nem assinatura com múltiplas chaves nesta versão.

Cabeçalhos: `webhook-id`, `webhook-timestamp` (Unix segundos) e `webhook-signature` (`v1,<base64>`). A mensagem assinada é `id.timestamp.` seguida dos bytes exatos enviados. O consumidor deve verificar assinatura em tempo constante, validar a janela temporal e deduplicar o ID. O HookFlow não implementa validação Standard Webhooks de entrada nesta versão. Os cabeçalhos adicionais `Idempotency-Key`, `X-HookFlow-Delivery-Id`, `X-HookFlow-Event-Id`, `X-HookFlow-Source` e `X-HookFlow-Event-Type` permanecem, mas a assinatura padrão não cobre esses metadados adicionais.

## Arquitetura e limites

- Ingress valida autenticação (GitHub HMAC, Stripe com timestamp, Asaas token ou Bearer genérico), JSON e quotas. Persiste bytes e revisão antes de HTTP 202; deduplicação por origem + ID externo.
- Inbox assíncrona: transforma payload usando JSON Pointer, literais e metadados; conflitos e erros ficam recuperáveis em failed. Fan-out transacional e snapshot por entrega.
- Scheduler SQLite: fair scheduling, uma entrega simultânea por nome, até oito workers globais, leases de 60 s, timeout HTTP de 20 s; tokens de lease impedem confirmações antigas. Interrupções ainda podem produzir duplicidades no destino.
- Retry: 10s, 60s, 5min, 15min, 1h, 4h, 8h e depois 8h; jitter até 20%. Retry-After em segundos ou data HTTP, limitado a 24h. Circuit breaker persistente após três falhas transitórias ou Retry-After positivo; pausa independente.
- Egress: allowlist por origem, DNS pinning IPv4, sem proxies ou redirects. IPs privados e loopback precisam de autorização explícita; ranges sensíveis bloqueados. IPv6 não suportado. Firewall de saída recomendado. Não há validação de rede executada neste ambiente.
- Capacidade: quotas globais e uniformes por origem/destino, limite de payload e reserva mínima em disco. Quota lógica não mede todo o SQLite/WAL. DLQ e eventos failed podem preencher capacidade, exigindo intervenção manual. Sem descarte automático.
- Painel: configuração revisionada e auditoria, transformação e simulação sem envio, histórico, payloads, métricas passivas, DLQ, redelivery. Pausa/descarte via API administrativa. Não há alertas externos, cofre de credenciais ou monitoramento ativo.

## API administrativa

Bearer token administrativo obrigatório.

| Método | Caminho |
| --- | --- |
| GET/PUT | /admin/config |
| GET | /admin/config/audit |
| GET | /admin/integrations |
| POST | /admin/simulate |
| GET | /admin/inbox |
| POST | /admin/inbox/{id}/reprocess |
| GET | /admin/events/{id} |
| GET | /admin/deliveries |
| GET | /admin/deliveries/{id}/payload |
| GET | /admin/deliveries/{id}/attempts |
| POST | /admin/deliveries/{id}/retry-now |
| POST | /admin/deliveries/{id}/redeliver |
| GET | /admin/metrics |
| GET | /admin/dlq |
| POST | /admin/dlq/{id}/discard |
| GET | /admin/destination-control |
| POST | /admin/destination-control/{name} |

Para receber eventos: POST `/hooks/{source}`. Para origens genéricas, envie Bearer, `X-Event-ID` e `X-Event-Type`. `/health` verifica acesso básico ao banco, não é garantia de funcionamento dos workers.

## Segurança e operação no UniTV

Não exponha a aplicação publicamente enquanto não estiver homologada. Use proxy/tunnel que exponha apenas `/hooks/` e restrinja o painel administrativo a rede confiável. O armazenamento eMMC do UniTV reportou desgaste excedido; prefira mídia saudável e backups externos. SQLite online: `sqlite3 hookflow.db '.backup backup.db'`; proteja o arquivo. Não copie apenas o banco principal com WAL ativo. Para eventos de produção críticos, use VPS como gateway principal.

## Validação desta versão

27 testes Python/SQLite executados com sucesso, incluindo SQL real de redelivery, nova identidade, preservação do ancestral, unicidade de fan-out original, rollback e rejeição de entregas pendentes. Sintaxe JS, Python, TOML e Bash verificada. Vetor de assinatura esperado calculado independentemente em Python; teste Rust correspondente e smoke com receptor verificador incluídos, mas **não executados** por ausência de Cargo/Rust. Não há benchmark ARM64 nem teste HTTP real. CI configurada, não executada neste ambiente.

## Próximos passos

Compilar e homologar antes de ampliar funcionalidades. Depois: controle visual de pausas e DLQ, exportação/retenção, alertas, backup, versionamento explícito de credenciais, idempotência de comandos administrativos e reprocessamento de eventos já processados. Testar falhas e segurança de rede no ambiente de implantação.

## v0.9.0 — Control Plane (parcial)

- Painel de circuitos com pausa/retomada inclusive para destinos ainda sem tráfego. Alertas locais de circuito aberto e reserva de disco, atualizados manualmente.
- Exportação individual de DLQ por `GET /admin/dlq/{id}/export`, autenticada, com snapshot consistente de evento, bytes originais e de saída em Base64 e histórico de tentativas. Não inclui credenciais ou snapshot de URL. O arquivo pode conter dados sensíveis; proteja-o. Não é um formato de importação.
- Descarte explícito no painel, com confirmação; exportar e descartar são ações independentes.
- Backup online com a API SQLite e restauração para caminho novo (Python 3, biblioteca padrão, Linux). Não copia TOML, segredos ou arquivos de instalação. Guarde esses itens separadamente com acesso restrito. Não restaure sobre um serviço em execução. O diretório de destino deve existir, ser privado e suportar hard links. Prefira armazenamento externo ao eMMC. Não inicie outra instância sobre uma cópia contendo entregas pendentes sem avaliar duplicação de efeitos.

```sh
python3 deploy/backup.py backup /var/lib/hookflow/hookflow.db /mnt/backup/hookflow.db
python3 deploy/backup.py restore-new /mnt/backup/hookflow.db /var/lib/hookflow/restored.db
```

Execute com permissões adequadas; antes de apontar o serviço para o banco restaurado, pare-o, ajuste propriedade para `hookflow:hookflow`, confirme configuração e segredos e considere o risco de reentrega. Não há backup agendado, retenção automática da DLQ, alertas externos ou cofre de credenciais nesta versão. Não há migração de versões anteriores. Testes Rust e HTTP continuam pendentes; não exponha publicamente.

## 1.0.0-rc.1 — candidata não homologada

Esta versão deriva do ZIP v0.9.0. Não é uma release estável. Não há binário nem Cargo.lock neste pacote: o ambiente não possui Cargo/rustc e não resolve static.rust-lang.org. Os 29 testes Python/SQLite passaram; compilação e testes HTTP não passaram pela etapa de execução. O teste de crash requer o executável e não foi executado com sucesso.

### Homologação

Em Linux com Rust estável, Python 3.11+ e Node.js:

```sh
cargo generate-lockfile
bash tests/validate.sh
```

Versionar Cargo.lock antes de publicar. O workflow CI prepara a compilação nativa em Ubuntu 24.04 x86-64 e ARM64, executa os testes e publica artefatos apenas após sucesso. O workflow ainda não foi executado; disponibilidade de runner depende da conta. Não usar o binário ARM64 sem homologar na placa.

### Backup agendado (opcional)

O instalador agora instala o utilitário e timer, sem ativá-lo automaticamente. Para a configuração padrão de banco em /var/lib/hookflow/hookflow.db, monte um volume externo, crie a pasta com acesso de escrita para hookflow e ajuste /etc/hookflow/backup.env. O script recusa executar quando o ponto de montagem não está ativo ou a pasta não está abaixo dele. Execute:

```sh
sudo systemctl start hookflow-backup.service
sudo systemctl enable --now hookflow-backup.timer
journalctl -u hookflow-backup.service
```

Se utilizar outro caminho de banco, ajuste o script antes de habilitar o timer. Backups não possuem retenção automática; monitore espaço externo e preserve os segredos e TOML separadamente. O timer não foi executado neste ambiente. Não há garantia contra desaparecimento do mount durante o backup.

### Critérios de promoção para 1.0 estável

- [ ] Cargo.lock versionado, compilação e testes Rust aprovados nas duas arquiteturas.
- [ ] Smoke e crash test aprovados.
- [ ] Auditoria de dependências e testes de egress/DNS reais.
- [ ] Backup agendado e restauração operacional validados em Linux.
- [ ] Medições de RAM, CPU, latência, throughput e armazenamento no UniTV.
- [ ] Testes prolongados de destino indisponível e recuperação de energia.

DLQ automática, cofre, alertas externos e quotas individuais configuráveis permanecem pendentes. Não expor publicamente antes da homologação. Utilizar banco novo; não há migrações.
