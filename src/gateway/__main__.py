"""Sobe o gateway com o worker rodando junto.

    python -m gateway
"""

from __future__ import annotations

import logging
import os
from pathlib import Path

from bitrix24_client import from_env

from .api import Metricas, Worker, criar_app
from .fila import EventoEnfileirado, Fila

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)-7s %(name)s %(message)s",
)
log = logging.getLogger("gateway")

TOKEN = os.environ.get("BITRIX_APPLICATION_TOKEN", "")
if not TOKEN:
    # Falhar na subida e melhor que expor um endpoint que aceita tudo.
    raise RuntimeError("BITRIX_APPLICATION_TOKEN nao definido")

fila = Fila(
    persistencia=Path(os.environ.get("FILA_ARQUIVO", "state/fila.json")),
    carta_morta=Path(os.environ.get("CARTA_MORTA", "state/carta-morta.jsonl")),
)
metricas = Metricas()
bx = from_env()


def processar(evento: EventoEnfileirado) -> None:
    """Reage ao evento. Substitua pela regra do seu fluxo."""
    if evento.entidade == "deal":
        negocio = bx.call("crm.deal.get", {"id": evento.entidade_id})
        log.info(
            "negocio %s agora em %s", evento.entidade_id, negocio.get("STAGE_ID")
        )


worker = Worker(fila, processar, metricas=metricas)
app = criar_app(fila, TOKEN, metricas)


@app.on_event("startup")
def _iniciar() -> None:
    worker.iniciar()


@app.on_event("shutdown")
def _parar() -> None:
    worker.parar()


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="127.0.0.1", port=int(os.environ.get("PORT", "8000")))
