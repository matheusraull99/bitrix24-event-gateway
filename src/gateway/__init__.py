"""Gateway de eventos do Bitrix24: recebe, deduplica, enfileira e processa."""

from .api import EVENTOS, Metricas, TokenInvalido, Worker, criar_app, montar_evento, validar_token
from .fila import JANELA_DEDUPE, MAX_TENTATIVAS, EventoEnfileirado, Fila

__version__ = "1.0.0"

__all__ = [
    "EVENTOS",
    "EventoEnfileirado",
    "Fila",
    "JANELA_DEDUPE",
    "MAX_TENTATIVAS",
    "Metricas",
    "TokenInvalido",
    "Worker",
    "criar_app",
    "montar_evento",
    "validar_token",
]
