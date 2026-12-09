# HookFlow

**HookFlow** é uma plataforma self-hosted para receber, gerenciar, transformar e encaminhar webhooks entre aplicações e serviços.

Desenvolvido em Rust, o projeto foi pensado para funcionar com poucos recursos, desde uma pequena VPS até um Raspberry Pi ou uma TV Box com Linux. A interface web, o motor de processamento e o armazenamento local fazem parte de uma única aplicação, sem depender de Docker, Redis ou de um servidor de banco de dados externo.

## Por que HookFlow?

Webhooks são uma forma simples de conectar sistemas, mas gerenciar essas integrações pode se tornar complicado quando existem diferentes formatos de dados, destinos indisponíveis ou eventos que precisam ser reenviados.

O HookFlow centraliza esse processo. Em vez de cada aplicação precisar implementar suas próprias regras de encaminhamento, retentativas e monitoramento, é possível configurar as conexões em um único lugar e acompanhar o que aconteceu com cada evento.

## Funcionalidades

- **Origens:** recebimento autenticado de webhooks do GitHub, Stripe, Asaas e aplicações que utilizam HTTP e JSON.
- **Conexões:** encaminhamento de eventos para um ou mais destinos, com filtros por tipo de evento e conteúdo.
- **Transformação de dados:** editor visual para selecionar campos, definir valores fixos e construir mensagens dinâmicas.
- **Integrações:** assistente de configuração com modelos para serviços como ntfy, Discord e Telegram.
- **Filas persistentes:** armazenamento de eventos antes do processamento, com recuperação de entregas interrompidas.
- **Retentativas:** backoff, circuit breaker, pausa e retomada de destinos e recuperação de entregas com falha (Dead Letter Queue).
- **Deduplicação:** identificação de eventos repetidos por origem, ID e conteúdo, dentro da política de retenção das chaves.
- **Monitoramento:** histórico de eventos, tentativas, payloads, métricas e diagnóstico de conectividade.
- **Playground:** endpoints temporários para capturar e inspecionar requisições HTTP.
- **Segurança:** autenticação, autorização de destinos, proteção contra SSRF e gerenciamento de credenciais com criptografia em repouso.

## Como funciona

```mermaid
flowchart LR
    A["GitHub / Stripe / APIs"] --> B["Recebimento e autenticação"]
    B --> C["Fila persistente"]
    C --> D["Filtros e transformação"]
    D --> E["Entrega"]
    E --> F["Serviços e aplicações"]
    E -->|Falha temporária| G["Retentativas"]
    G --> E
    E -->|Falha definitiva| H["Dead Letter Queue"]
```

Um evento pode ser encaminhado para vários destinos independentes. Se um serviço estiver indisponível, o HookFlow pode continuar processando as entregas destinadas aos demais serviços, respeitando os limites compartilhados de armazenamento e processamento.

As entregas seguem o modelo *at-least-once*. Os consumidores devem utilizar a chave de idempotência enviada pelo HookFlow para evitar efeitos duplicados quando uma entrega precisar ser repetida.

## Instalação

### Requisitos

- Linux ou macOS para compilação e execução.
- Rust e Cargo (toolchain estável).
- OpenSSL CLI para gerar os segredos iniciais.

### Executando localmente

Clone o repositório e compile o projeto:

```bash
git clone https://github.com/fpedrolucas95/hookflow.git
cd hookflow
cargo build --release --locked
```

Crie a configuração e os segredos:

```bash
cp hookflow.example.toml hookflow.toml

export HOOKFLOW_ADMIN_TOKEN="$(openssl rand -hex 32)"
export HOOKFLOW_PERSONAL_SECRET="$(openssl rand -hex 32)"

./target/release/hookflow hookflow.toml
```

Acesse [http://localhost:8080](http://localhost:8080) e utilize o valor de `HOOKFLOW_ADMIN_TOKEN` uma única vez para criar a senha administrativa. Depois, o navegador pode permanecer conectado por até 30 dias.

Utilize um caminho de banco de dados novo se a versão instalada não reconhecer o schema existente. O HookFlow não apaga bancos incompatíveis automaticamente.

O arquivo [hookflow.example.toml](hookflow.example.toml) inclui uma origem genérica e um destino local de exemplo na porta 9090. Esse destino só funciona se houver um serviço HTTP recebendo eventos nesse endereço.

### Instalando como serviço no Linux

Em distribuições com systemd, o projeto disponibiliza um instalador:

```bash
sudo bash deploy/install.sh target/release/hookflow
```

Confira a configuração em `/etc/hookflow/hookflow.toml` e inicie o serviço:

```bash
sudo systemctl enable --now hookflow
```

O instalador também disponibiliza scripts de backup e uma unidade systemd para agendamento de cópias do banco.

## Sua primeira integração

Uma maneira simples de experimentar o HookFlow é enviar uma notificação utilizando o [ntfy](https://ntfy.sh), que permite testar notificações sem criar uma conta.

1. Acesse **Conexões** e abra o assistente de integração.
2. Selecione o modelo **ntfy** e informe um identificador e um canal de teste.
3. Confirme a autorização do destino e crie a integração.
4. Abra o canal correspondente em `https://ntfy.sh/<canal>`.
5. Utilize **Testar agora** para simular a transformação ou enviar uma notificação real.
6. Acompanhe o evento e suas tentativas de entrega na interface.

A simulação não realiza requisições externas. O teste real passa pela mesma fila de processamento utilizada pelos webhooks recebidos de outros sistemas.

Canais públicos do ntfy não são privados: utilize dados fictícios e um identificador aleatório.

## Desempenho

O projeto busca manter um baixo consumo de memória e CPU mesmo em dispositivos com recursos limitados.

Uma build anterior foi testada em uma UniTV V10 com processador Allwinner H616 (ARM64), aproximadamente 1 GB de RAM e armazenamento eMMC.

| Cenário | Resultado observado |
| --- | ---: |
| Tamanho do executável | 8,54 MiB |
| Memória RSS em repouso | 9,31 MiB |
| CPU em repouso (um núcleo) | 0,033% |
| Latência p95 a 10 eventos/s | 9,08 ms |
| Fan-out de 100 eventos para 4 destinos | 400 entregas concluídas |
| Rajada de 5.000 eventos, 1 worker | 5.000 entregas concluídas |
| Pico de RSS nessa rajada | 20,52 MiB |

Os resultados correspondem a testes locais com payloads de aproximadamente 1 KiB e não representam uma garantia de capacidade em produção nem uma medição da build atual. O servidor receptor, o armazenamento, a quantidade de destinos e a latência da rede influenciam o desempenho.

É possível reproduzir os benchmarks em Linux:

```bash
python3 benchmarks/run.py --scenario steady --events 100 --workers 2
python3 benchmarks/run.py --scenario burst --events 5000 --workers 1 --concurrency 32 --timeout 300
```

## Segurança e operação

O painel administrativo deve permanecer em uma rede confiável ou ser acessado por um túnel. Para receber webhooks externos, utilize um proxy reverso ou túnel HTTPS que exponha apenas as rotas necessárias de recebimento.

- Novas origens de destino podem ser autorizadas pela interface; exceções para endereços privados exigem configuração explícita no servidor.
- A resolução DNS é validada em cada tentativa; redirecionamentos e proxies HTTP automáticos são desabilitados.
- Credenciais gerenciadas são protegidas com AES-256-GCM. A chave fica em `<database>.vault-key`, com permissões privadas. Guarde uma cópia segura e separada da chave: o backup do SQLite sozinho não permite restaurar essas credenciais.
- Tokens incluídos diretamente em URLs, payloads ou valores fixos de transformação não são protegidos pelo cofre. Evite armazenar segredos nesses campos.
- Os limites de armazenamento são mecanismos de admissão, não quotas físicas rígidas do sistema de arquivos. Eventos com falha retidos podem exigir intervenção.
- O diagnóstico HTTP utiliza HEAD sem credenciais. Uma resposta HTTP indica conectividade, mas não comprova que o destino aceitará um webhook real.

## Tecnologias

- **Rust** — motor de processamento.
- **Axum e Tokio** — servidor HTTP e execução assíncrona.
- **SQLite e SQLx** — persistência de eventos, entregas e configurações.
- **HTML, CSS e JavaScript** — interface web incorporada ao executável.

## Estrutura do projeto

```text
├── assets/          # Interface web
├── benchmarks/      # Testes de desempenho
├── deploy/          # Instalação, systemd e backup
├── docs/            # Documentação técnica
├── sql/             # Consultas de processamento e entrega
├── src/             # Motor de webhooks e API
├── tests/           # Testes automatizados
└── schema.sql       # Estrutura do banco de dados
```

## Desenvolvimento e testes

O projeto inclui testes de integração, recuperação após interrupção, isolamento de destinos, transformação, Playground e gerenciamento de integrações.

```bash
cargo fmt --all -- --check
cargo check --all-targets --locked
cargo clippy --all-targets --locked -- -D warnings
bash tests/validate.sh
```

A bateria utiliza Python 3.11+ e Node.js. O pipeline do GitHub Actions contempla Linux x86-64 e ARM64, além de auditoria de dependências.

## Contribuições

O HookFlow está em desenvolvimento ativo. Issues, sugestões e pull requests são bem-vindos, especialmente relacionados à confiabilidade das entregas, experiência de integração e execução em hardware de baixo consumo.

Consulte a documentação e os resultados do CI antes de utilizar o projeto em ambientes críticos.

## Licença

O HookFlow é um projeto de código aberto distribuído sob a licença MIT. Consulte o arquivo [LICENSE](LICENSE) para mais detalhes.

### Acesso administrativo

Configure `admin_origin` com a origem exata do navegador (por padrão `http://localhost:<porta>`). Para acesso remoto utilize HTTPS, com a origem correspondente configurada; não exponha a administração no endpoint público de webhooks. A sessão usa cookie HttpOnly, SameSite=Strict e Secure em HTTPS; alterações exigem origem e cabeçalho CSRF. Senhas são derivadas com PBKDF2-HMAC-SHA256 (600 mil iterações e salt aleatório). Sessões são revogáveis e seus tokens são armazenados apenas como hashes no SQLite. O token administrativo original continua sendo a credencial da API e de recuperação. Alterar a senha revoga todas as sessões. WebAuthn/passkeys não estão implementados nesta alteração.
