"""Fila em disco com deduplicação, ordem por entidade e carta morta.

O Bitrix24 entrega evento **pelo menos uma vez**, não exatamente uma vez.
Editar um negócio dispara `ONCRMDEALUPDATE` — e às vezes duas ou três vezes,
porque o portal reenvia quando o handler demora ou responde com erro.

Três propriedades, então:

**Deduplicação.** Mesmo evento na mesma entidade dentro de uma janela curta é
o mesmo fato. Processar duas vezes duplica a ação que ele dispara.

**Ordem por entidade.** Dois updates do mesmo negócio precisam ser
processados na ordem em que chegaram. Entre negócios diferentes, a ordem não
importa — e serializar tudo desperdiça a paralelização de graça.

**Carta morta.** Um evento que falha para sempre não pode travar a fila da
entidade dele. Depois de N tentativas ele sai para um arquivo separado, onde
alguém olha depois.
"""

from __future__ import annotations

import json
import logging
import threading
from collections import defaultdict, deque
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

log = logging.getLogger("gateway")

#: Janela de deduplicação, em segundos. O portal reenvia rápido; eventos
#: legítimos do mesmo negócio raramente chegam a menos de 5 s um do outro.
JANELA_DEDUPE = 5.0

#: Tentativas antes de mandar para a carta morta.
MAX_TENTATIVAS = 5


@dataclass
class EventoEnfileirado:
    """Um evento aguardando processamento."""

    id: str
    tipo: str
    entidade: str
    entidade_id: str
    recebido_em: float
    dados: dict[str, Any] = field(default_factory=dict)
    tentativas: int = 0
    ultimo_erro: str = ""

    @property
    def chave_ordem(self) -> str:
        """Eventos com a mesma chave são processados em série."""
        return f"{self.entidade}:{self.entidade_id}"

    @property
    def chave_dedupe(self) -> str:
        return f"{self.tipo}:{self.entidade}:{self.entidade_id}"

    def como_dicionario(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "tipo": self.tipo,
            "entidade": self.entidade,
            "entidade_id": self.entidade_id,
            "recebido_em": self.recebido_em,
            "dados": self.dados,
            "tentativas": self.tentativas,
            "ultimo_erro": self.ultimo_erro,
        }

    @classmethod
    def do_dicionario(cls, dados: dict[str, Any]) -> EventoEnfileirado:
        return cls(**dados)


class Fila:
    """Fila em memória com persistência e ordem por entidade.

    Em memória com espelho em disco, não um broker: o volume de eventos de um
    portal Bitrix cabe folgadamente num processo, e trazer Redis ou RabbitMQ
    para isso adiciona uma peça a manter sem resolver nenhum problema real.
    """

    def __init__(
        self,
        *,
        persistencia: Path | None = None,
        carta_morta: Path | None = None,
        janela_dedupe: float = JANELA_DEDUPE,
        max_tentativas: int = MAX_TENTATIVAS,
    ) -> None:
        self.persistencia = persistencia
        self.carta_morta = carta_morta
        self.janela_dedupe = janela_dedupe
        self.max_tentativas = max_tentativas

        self._filas: dict[str, deque[EventoEnfileirado]] = defaultdict(deque)
        self._em_processamento: set[str] = set()
        self._visto_em: dict[str, float] = {}
        self._lock = threading.Lock()

        if persistencia:
            self._restaurar()

    # ------------------------------------------------------------------ #

    def enfileirar(self, evento: EventoEnfileirado) -> bool:
        """Adiciona o evento; devolve ``False`` se foi descartado por duplicata."""
        with self._lock:
            anterior = self._visto_em.get(evento.chave_dedupe)
            if anterior is not None and evento.recebido_em - anterior < self.janela_dedupe:
                log.debug("evento duplicado descartado: %s", evento.chave_dedupe)
                return False

            self._visto_em[evento.chave_dedupe] = evento.recebido_em
            self._filas[evento.chave_ordem].append(evento)
            self._limpar_dedupe(evento.recebido_em)

        self._persistir()
        return True

    def proximo(self) -> EventoEnfileirado | None:
        """Retira o próximo evento de uma entidade que não está sendo processada.

        Pular entidades ocupadas é o que dá paralelismo entre negócios
        diferentes mantendo a série dentro de cada um.
        """
        with self._lock:
            for chave, fila in self._filas.items():
                if chave in self._em_processamento or not fila:
                    continue
                self._em_processamento.add(chave)
                return fila[0]
        return None

    def concluir(self, evento: EventoEnfileirado) -> None:
        """Marca como processado e libera a entidade."""
        with self._lock:
            fila = self._filas.get(evento.chave_ordem)
            if fila and fila[0].id == evento.id:
                fila.popleft()
            if not fila:
                self._filas.pop(evento.chave_ordem, None)
            self._em_processamento.discard(evento.chave_ordem)
        self._persistir()

    def falhar(self, evento: EventoEnfileirado, erro: str) -> bool:
        """Registra a falha; devolve ``True`` se foi para a carta morta.

        Enquanto o evento não esgota as tentativas, ele **permanece na frente
        da fila da entidade dele** — reordenar aqui quebraria a garantia de
        ordem que é a razão de a fila existir.
        """
        with self._lock:
            evento.tentativas += 1
            evento.ultimo_erro = erro
            self._em_processamento.discard(evento.chave_ordem)

            if evento.tentativas < self.max_tentativas:
                self._persistir_sem_lock()
                return False

            fila = self._filas.get(evento.chave_ordem)
            if fila and fila[0].id == evento.id:
                fila.popleft()
            if not fila:
                self._filas.pop(evento.chave_ordem, None)

        log.error(
            "evento %s para carta morta apos %d tentativas: %s",
            evento.id, evento.tentativas, erro,
        )
        self._gravar_carta_morta(evento)
        self._persistir()
        return True

    def pendentes(self) -> int:
        with self._lock:
            return sum(len(f) for f in self._filas.values())

    def entidades_com_fila(self) -> int:
        with self._lock:
            return len(self._filas)

    def drenar(self) -> Iterator[EventoEnfileirado]:
        """Percorre tudo que está na fila, em ordem, sem remover."""
        with self._lock:
            for fila in self._filas.values():
                yield from list(fila)

    # ------------------------------------------------------------------ #

    def _limpar_dedupe(self, agora: float) -> None:
        """Esquece chaves fora da janela — senão o dicionário cresce sem fim."""
        limite = agora - self.janela_dedupe * 10
        self._visto_em = {k: v for k, v in self._visto_em.items() if v > limite}

    def _persistir(self) -> None:
        if not self.persistencia:
            return
        with self._lock:
            self._persistir_sem_lock()

    def _persistir_sem_lock(self) -> None:
        if not self.persistencia:
            return
        eventos = [e.como_dicionario() for f in self._filas.values() for e in f]
        self.persistencia.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.persistencia.with_suffix(".tmp")
        tmp.write_text(json.dumps(eventos, ensure_ascii=False), encoding="utf-8")
        tmp.replace(self.persistencia)

    def _restaurar(self) -> None:
        """Recarrega a fila de um reinício.

        Fila perdida no restart significa evento perdido, e evento de CRM
        perdido é negócio que não avançou.
        """
        if not self.persistencia or not self.persistencia.exists():
            return
        try:
            for bruto in json.loads(self.persistencia.read_text("utf-8")):
                evento = EventoEnfileirado.do_dicionario(bruto)
                self._filas[evento.chave_ordem].append(evento)
        except (json.JSONDecodeError, TypeError, OSError) as exc:
            log.error("fila persistida ilegivel (%s); comecando vazia", exc)

    def _gravar_carta_morta(self, evento: EventoEnfileirado) -> None:
        if not self.carta_morta:
            return
        self.carta_morta.parent.mkdir(parents=True, exist_ok=True)
        with self.carta_morta.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(evento.como_dicionario(), ensure_ascii=False) + "\n")
