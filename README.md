# bitrix24-event-gateway

Recebe os eventos do Bitrix24 (`ONCRMDEALUPDATE` e companhia) e os processa
com **deduplicação, ordem por entidade e carta morta** — sem trazer um broker
para a mesa.

![Python](https://img.shields.io/badge/python-3.10%2B-blue)
![FastAPI](https://img.shields.io/badge/fastapi-0.110%2B-teal)
![Testes](https://img.shields.io/badge/testes-34%20passando-brightgreen)
![Licença](https://img.shields.io/badge/licença-MIT-lightgrey)

---

## Três coisas que o Bitrix não avisa

### 1. Ele manda formulário, não JSON

```
event=ONCRMDEALUPDATE&data%5BFIELDS%5D%5BID%5D=1042&auth%5Bapplication_token%5D=...
```

`await request.json()` levanta exceção, o handler devolve 500, e o portal
passa a **reenviar o evento indefinidamente**. Este gateway lê
`await request.form()` e busca a chave achatada `data[FIELDS][ID]`.

### 2. A autenticação não é HMAC

Diferente de webhook de assinatura, o Bitrix envia um `application_token` no
corpo. A comparação ainda precisa ser em tempo constante — e aqui os dois
lados passam por SHA-256 antes do `compare_digest`, para o **comprimento** do
token também não vazar pelo tempo de resposta.

### 3. Entrega é *pelo menos uma vez*

Editar um negócio dispara `ONCRMDEALUPDATE` — e às vezes duas ou três vezes,
porque o portal reenvia quando o handler demora. Sem deduplicação, cada ação
disparada pelo evento acontece em duplicata.

---

## Como a fila funciona

```mermaid
flowchart TD
    A[POST /eventos] --> B{application_token}
    B -->|inválido| X[401 — não enfileira]
    B -->|válido| C{evento conhecido?}
    C -->|não| Y[202 ignorado]
    C -->|sim| D{duplicado na janela?}
    D -->|sim| Z[202 duplicado]
    D -->|não| E[fila da entidade]
    E --> F[worker]
    F --> G{deu certo?}
    G -->|sim| H[conclui e libera a entidade]
    G -->|não, < N| I[volta para a frente da fila]
    G -->|não, = N| J[carta morta]
```

**Ordem por entidade, paralelismo entre entidades.** Dois updates do negócio
1042 são processados em série; o negócio 1043 roda ao mesmo tempo.
Serializar tudo desperdiçaria paralelização de graça.

**Falha volta para a *frente* da fila.** Reordenar aqui quebraria a garantia
de ordem — que é a razão de a fila existir.

**Carta morta não trava a entidade.** Um evento que falha para sempre sai
para um `.jsonl` separado e a fila daquele negócio volta a andar.

---

## Uso

```bash
pip install -e ".[dev]"
cp .env.example .env   # BITRIX_WEBHOOK e BITRIX_APPLICATION_TOKEN

python -m gateway
```

Registre o handler no portal:

```python
bx.call("event.bind", {
    "event": "ONCRMDEALUPDATE",
    "handler": "https://seu-servidor.com.br/eventos",
})
```

`GET /metricas` devolve recebidos, duplicados, ignorados, recusados,
processados, falhados, carta morta e o tamanho da fila.

---

## Decisões técnicas

**Fila em memória com espelho em disco, não Redis.** O volume de eventos de
um portal Bitrix cabe folgadamente num processo. Trazer um broker adiciona uma
peça para manter, monitorar e subir — sem resolver nenhum problema que exista
aqui.

**Mas a fila é persistida.** Fila perdida no restart é evento perdido, e
evento de CRM perdido é negócio que não avançou. O arquivo é regravado a cada
mudança, com troca atômica.

**Arquivo de fila corrompido começa vazio, não derruba.** É o oposto da regra
do checkpoint no [orquestrador de lotes](../16-bitrix24-batch-orchestrator) —
e de propósito: lá o risco de reprocessar é duplicar escrita; aqui o pior caso
é perder eventos que o portal reenviará.

**Worker em thread, não em processo.** O trabalho é de entrada e saída
(chamadas REST) e o GIL não atrapalha. Processo separado exigiria fila
compartilhada de verdade e traria o problema que a simplicidade evita.

**Evento desconhecido responde 202.** Um 4xx faria o portal reenviar
indefinidamente um evento que nunca será tratado.

**A janela de dedupe é limpa periodicamente.** Sem isso, o dicionário de
chaves vistas vira vazamento de memória num serviço que roda por meses.

---

## Testes

```bash
pytest -q
```

34 testes. Os que mais importam: o corpo em `x-www-form-urlencoded` real, a
serialização por entidade, o evento que falha voltando para a frente da fila,
e a carta morta que não trava a entidade.

## Licença

MIT.
