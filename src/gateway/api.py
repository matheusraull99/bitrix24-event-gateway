"""Endpoint que recebe os eventos do Bitrix24 e o worker que os consome.

A autenticação de evento do Bitrix **não é HMAC**. O portal envia um
``application_token`` no corpo, em `application/x-www-form-urlencoded` — não
em JSON, o que já derruba quem espera `await request.json()`. A comparação
desse token ainda precisa ser em tempo constante, pelo mesmo motivo de
qualquer segredo.
"""

from __future__ import annotations

import hashlib
import hmac
import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from fastapi import FastAPI, Request, Response

from .fila import EventoEnfileirado, Fila

log = logging.getLogger("gateway")

#: Mapa de evento do Bitrix para (entidade, chave do ID no payload).
EVENTOS = {
    "ONCRMDEALADD": ("deal", "ID"),
    "ONCRMDEALUPDATE": ("deal", "ID"),
    "ONCRMDEALDELETE": ("deal", "ID"),
    "ONCRMLEADADD": ("lead", "ID"),
    "ONCRMLEADUPDATE": ("lead", "ID"),
    "ONCRMCONTACTADD": ("contact", "ID"),
    "ONCRMCONTACTUPDATE": ("contact", "ID"),
    "ONCRMCOMPANYUPDATE": ("company", "ID"),
}


class TokenInvalido(ValueError):
    """`application_token` ausente ou diferente do configurado."""


def validar_token(recebido: str, esperado: str) -> None:
    """Compara o `application_token` em tempo constante.

    Raises:
        TokenInvalido: token ausente, não configurado ou diferente.
    """
    if not esperado:
        raise TokenInvalido("APPLICATION_TOKEN nao configurado no servidor")
    if not recebido:
        raise TokenInvalido("requisicao sem application_token")
    # Hash dos dois lados antes de comparar: iguala o comprimento e evita que
    # o tamanho do token vaze pelo tempo de resposta.
    a = hashlib.sha256(recebido.encode()).digest()
    b = hashlib.sha256(esperado.encode()).digest()
    if not hmac.compare_digest(a, b):
        raise TokenInvalido("application_token nao confere")


def montar_evento(formulario: dict[str, Any], agora: float) -> EventoEnfileirado:
    """Converte o formulário do Bitrix num evento da fila.

    O portal envia campos aninhados na notação de array do PHP:
    ``data[FIELDS][ID]``. O parser de formulário do Starlette entrega isso
    como chave literal, então a leitura é por nome achatado mesmo.

    Raises:
        ValueError: evento desconhecido ou sem ID de entidade.
    """
    tipo = str(formulario.get("event", "")).upper()
    if tipo not in EVENTOS:
        raise ValueError(f"evento nao tratado: {tipo!r}")

    entidade, chave = EVENTOS[tipo]
    entidade_id = str(
        formulario.get(f"data[FIELDS][{chave}]")
        or formulario.get(f"data[FIELDS][{chave.lower()}]")
        or ""
    )
    if not entidade_id:
        raise ValueError(f"evento {tipo} sem ID de entidade")

    return EventoEnfileirado(
        id=f"{tipo}:{entidade_id}:{agora:.3f}",
        tipo=tipo,
        entidade=entidade,
        entidade_id=entidade_id,
        recebido_em=agora,
        dados=dict(formulario),
    )


@dataclass
class Metricas:
    """Contadores expostos em ``/metricas``."""

    recebidos: int = 0
    duplicados: int = 0
    ignorados: int = 0
    recusados: int = 0
    processados: int = 0
    falhados: int = 0
    carta_morta: int = 0


def criar_app(fila: Fila, token: str, metricas: Metricas | None = None) -> FastAPI:
    """Monta o app com o endpoint de eventos."""
    metricas = metricas or Metricas()
    app = FastAPI(title="Gateway de eventos do Bitrix24", version="1.0.0")

    @app.get("/saude")
    def saude() -> dict[str, Any]:
        return {"status": "ok", "pendentes": fila.pendentes()}

    @app.get("/metricas")
    def ver_metricas() -> dict[str, Any]:
        return {
            **metricas.__dict__,
            "pendentes": fila.pendentes(),
            "entidades_com_fila": fila.entidades_com_fila(),
        }

    @app.post("/eventos", status_code=202)
    async def receber(request: Request, response: Response) -> dict[str, str]:
        # O Bitrix manda formulario, nao JSON. `await request.json()` aqui
        # levanta e o portal passa a reenviar o evento indefinidamente.
        formulario = dict(await request.form())

        try:
            validar_token(str(formulario.get("auth[application_token]", "")), token)
        except TokenInvalido as exc:
            metricas.recusados += 1
            log.warning("evento recusado: %s", exc)
            response.status_code = 401
            return {"erro": str(exc)}

        metricas.recebidos += 1
        try:
            evento = montar_evento(formulario, time.time())
        except ValueError as exc:
            metricas.ignorados += 1
            return {"resultado": f"ignorado: {exc}"}

        if not fila.enfileirar(evento):
            metricas.duplicados += 1
            return {"resultado": "duplicado"}

        return {"resultado": "enfileirado", "id": evento.id}

    return app


class Worker:
    """Consome a fila num thread separado.

    Thread e não processo: o trabalho é de entrada e saída (chamadas REST), e
    o GIL não atrapalha nada aqui. Um processo separado exigiria fila
    compartilhada de verdade e traria o problema que a simplicidade evita.
    """

    def __init__(
        self,
        fila: Fila,
        processar: Callable[[EventoEnfileirado], None],
        *,
        metricas: Metricas | None = None,
        intervalo: float = 0.5,
    ) -> None:
        self.fila = fila
        self.processar = processar
        self.metricas = metricas or Metricas()
        self.intervalo = intervalo
        self._parar = threading.Event()
        self._thread: threading.Thread | None = None

    def iniciar(self) -> None:
        self._thread = threading.Thread(target=self._laco, daemon=True, name="worker")
        self._thread.start()
        log.info("worker iniciado")

    def parar(self, timeout: float = 5.0) -> None:
        self._parar.set()
        if self._thread:
            self._thread.join(timeout)

    def passo(self) -> bool:
        """Processa um evento; devolve ``False`` quando a fila está vazia.

        Separado do laço para o teste conseguir rodar um passo por vez, sem
        thread nem espera.
        """
        evento = self.fila.proximo()
        if evento is None:
            return False

        try:
            self.processar(evento)
        except Exception as exc:  # noqa: BLE001 - um evento ruim nao para a fila
            self.metricas.falhados += 1
            if self.fila.falhar(evento, str(exc)):
                self.metricas.carta_morta += 1
        else:
            self.metricas.processados += 1
            self.fila.concluir(evento)
        return True

    def _laco(self) -> None:
        while not self._parar.is_set():
            if not self.passo():
                self._parar.wait(self.intervalo)
