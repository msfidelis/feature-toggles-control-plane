# Feature toggles: control plane e data planes

Prova de conceito de um control plane que cadastra feature-toggles por namespace via REST e as distribui a N data planes por streams gRPC bidirecionais.

| Diretório | Conteúdo |
|---|---|
| [`control-plane/`](control-plane) | Módulo Go: API REST, servidor gRPC, hub e drivers PostgreSQL e BBolt |
| [`data-plane/`](data-plane) | Módulo Go: cliente mock que imprime as toggles recebidas |
| [`frontend/`](frontend) | Módulo Go: interface web para criar namespaces e criar ou editar toggles |
| [`proto/`](proto) | Contrato gRPC entre control plane e data plane |
| [`docs/GUIA-TOGGLES.md`](docs/GUIA-TOGGLES.md) | Como cadastrar e editar toggles |
| [`docs/ARTIGO.md`](docs/ARTIGO.md) | Artigo: blueprint, trade-offs e medições |
| [`docs/ARQUITETURA.md`](docs/ARQUITETURA.md) | Requisitos, arquitetura, fluxos, falhas e decisões |

## Executar

Requer Docker Compose. O ambiente sobe um Postgres, duas réplicas do control plane, três data planes e o frontend.

```bash
PUSH_INTERVAL=10s PULL_INTERVAL=15s make up
make logs        # em outro terminal
open http://localhost:3000
./demo.sh        # em um banco vazio: cria, altera e remove toggles
make down        # mantém os dados no volume
```

Sem Docker, com réplica única sobre BBolt (requer Go 1.26):

```bash
make run-bbolt
NAMESPACE=checkout make run-data-plane   # em outro terminal
make run-frontend                        # em outro terminal
```

## API REST

| Método e rota | Efeito |
|---|---|
| `GET /v1/namespaces` | Lista os namespaces |
| `POST /v1/namespaces` | Cria um namespace vazio: `{"name":"checkout"}` |
| `GET /v1/namespaces/{ns}/toggles` | Revisão e todas as toggles |
| `POST /v1/namespaces/{ns}/toggles` | Cria a toggle e, se não existir, o namespace |
| `GET /v1/namespaces/{ns}/toggles/{key}` | Lê uma toggle |
| `PUT /v1/namespaces/{ns}/toggles/{key}` | Substitui valor e descrição; o tipo é obrigatório e imutável |
| `DELETE /v1/namespaces/{ns}/toggles/{key}` | Remove |
| `GET /v1/namespaces/{ns}/clients` | Data planes conectados e estado de convergência |
| `GET /healthz`, `GET /readyz` | Processo vivo; banco acessível |

```bash
curl -X POST localhost:8081/v1/namespaces/checkout/toggles \
  -d '{"key":"new-cart","type":"bool","value":true}'
```

Tipos: `bool`, `string`, `number` (float64) e `json`. Erros: `400` entrada inválida, `404` inexistente, `409` duplicada ou troca de tipo.

## Configuração

Control plane (variáveis de ambiente):

| Variável | Padrão | Descrição |
|---|---|---|
| `STORE_DRIVER` | `postgres` | `postgres` ou `bbolt` |
| `DATABASE_URL` | `postgres://toggles:toggles@localhost:5432/toggles` | Conexão do driver Postgres |
| `BBOLT_PATH` | `toggles.db` | Arquivo do driver BBolt |
| `PUSH_INTERVAL` | `30s` | Intervalo do push proativo |
| `HTTP_ADDR`, `GRPC_ADDR` | `:8080`, `:9090` | Endereços de escuta |
| `REPLICA_ID` | hostname | Identificador, único por réplica |
| `MAX_CONNECTION_AGE` | `30m` | Idade máxima de uma conexão gRPC |
| `LOG_LEVEL` | `info` | `debug` registra cada push |

Data plane (variável ou flag):

| Variável | Flag | Padrão |
|---|---|---|
| `CONTROL_PLANE_ADDR` | `-addr` | `localhost:9090` |
| `NAMESPACE` | `-namespace` | `default` |
| `CLIENT_ID` | `-client-id` | hostname |
| `PULL_INTERVAL` | `-pull-interval` | `60s`; intervalo do pull proativo, `0` desativa |
| `REJECT_KEY` | `-reject-key` | vazio; responde NACK a mensagens com esta chave |

Frontend (variáveis de ambiente):

| Variável | Padrão | Descrição |
|---|---|---|
| `CONTROL_PLANE_URL` | `http://localhost:8080` | API REST para onde `/v1` é repassado |
| `HTTP_ADDR` | `:3000` | Endereço de escuta |

No Compose, `FRONTEND_PORT` muda a porta publicada. O frontend não tem autenticação: quem o acessa pode alterar qualquer toggle.

Ao atualizar a partir de uma versão sem pull, troque primeiro o control plane: uma réplica antiga encerra o stream ao receber um `Pull`.

## Desenvolvimento

```bash
make test            # sem dependências externas
make test-postgres   # inclui o driver Postgres e a propagação entre réplicas
make proto           # regenera o código gRPC nos dois módulos
```
