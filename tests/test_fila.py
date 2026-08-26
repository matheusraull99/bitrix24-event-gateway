"""Testes da fila: deduplicação, ordem por entidade e carta morta."""

from __future__ import annotations

import json

from gateway.fila import EventoEnfileirado, Fila


def evento(entidade_id="1042", tipo="ONCRMDEALUPDATE", em=1000.0, sufixo="") -> EventoEnfileirado:
    return EventoEnfileirado(
        id=f"{tipo}:{entidade_id}:{em}{sufixo}",
        tipo=tipo,
        entidade="deal",
        entidade_id=entidade_id,
        recebido_em=em,
    )


class TestDeduplicacao:
    def test_evento_repetido_na_janela_e_descartado(self):
        """O Bitrix entrega pelo menos uma vez, nao exatamente uma vez."""
        fila = Fila(janela_dedupe=5.0)
        assert fila.enfileirar(evento(em=1000.0))
        assert not fila.enfileirar(evento(em=1002.0, sufixo="b"))
        assert fila.pendentes() == 1

    def test_fora_da_janela_e_aceito(self):
        fila = Fila(janela_dedupe=5.0)
        fila.enfileirar(evento(em=1000.0))
        assert fila.enfileirar(evento(em=1010.0, sufixo="b"))
        assert fila.pendentes() == 2

    def test_entidades_diferentes_nao_se_deduplicam(self):
        fila = Fila()
        assert fila.enfileirar(evento(entidade_id="1042"))
        assert fila.enfileirar(evento(entidade_id="1043"))

    def test_tipos_diferentes_na_mesma_entidade_nao_se_deduplicam(self):
        fila = Fila()
        assert fila.enfileirar(evento(tipo="ONCRMDEALUPDATE"))
        assert fila.enfileirar(evento(tipo="ONCRMDEALADD"))

    def test_dedupe_nao_cresce_sem_fim(self):
        """Sem limpeza, o dicionario de vistos vira vazamento de memoria."""
        fila = Fila(janela_dedupe=1.0)
        for i in range(200):
            fila.enfileirar(evento(entidade_id=str(i), em=1000.0 + i))
        assert len(fila._visto_em) < 50


class TestOrdemPorEntidade:
    def test_dois_eventos_da_mesma_entidade_sao_serializados(self):
        fila = Fila(janela_dedupe=0)
        primeiro, segundo = evento(em=1000.0), evento(em=1001.0, sufixo="b")
        fila.enfileirar(primeiro)
        fila.enfileirar(segundo)

        pego = fila.proximo()
        assert pego.id == primeiro.id
        assert fila.proximo() is None, "a entidade esta ocupada"

        fila.concluir(pego)
        assert fila.proximo().id == segundo.id

    def test_entidades_diferentes_rodam_em_paralelo(self):
        """Serializar tudo desperdicaria a paralelizacao de graca."""
        fila = Fila()
        fila.enfileirar(evento(entidade_id="1042"))
        fila.enfileirar(evento(entidade_id="1043"))

        a = fila.proximo()
        b = fila.proximo()
        assert a and b and a.entidade_id != b.entidade_id

    def test_fila_vazia_devolve_none(self):
        assert Fila().proximo() is None

    def test_concluir_libera_a_entidade(self):
        fila = Fila()
        fila.enfileirar(evento())
        pego = fila.proximo()
        fila.concluir(pego)
        assert fila.pendentes() == 0
        assert fila.entidades_com_fila() == 0


class TestFalhas:
    def test_evento_volta_para_a_frente_da_fila(self):
        """Reordenar aqui quebraria a garantia de ordem por entidade."""
        fila = Fila(janela_dedupe=0, max_tentativas=3)
        primeiro, segundo = evento(em=1000.0), evento(em=1001.0, sufixo="b")
        fila.enfileirar(primeiro)
        fila.enfileirar(segundo)

        pego = fila.proximo()
        assert not fila.falhar(pego, "portal fora")
        assert fila.proximo().id == primeiro.id, "o mesmo evento tenta de novo"

    def test_vai_para_carta_morta_apos_o_limite(self, tmp_path):
        caminho = tmp_path / "dlq.jsonl"
        fila = Fila(carta_morta=caminho, max_tentativas=2)
        fila.enfileirar(evento())

        assert not fila.falhar(fila.proximo(), "erro 1")
        assert fila.falhar(fila.proximo(), "erro 2")

        assert fila.pendentes() == 0, "nao pode travar a fila da entidade"
        linhas = caminho.read_text("utf-8").strip().splitlines()
        assert json.loads(linhas[0])["ultimo_erro"] == "erro 2"

    def test_evento_morto_nao_bloqueia_o_proximo(self):
        fila = Fila(janela_dedupe=0, max_tentativas=1)
        primeiro, segundo = evento(em=1000.0), evento(em=1001.0, sufixo="b")
        fila.enfileirar(primeiro)
        fila.enfileirar(segundo)

        fila.falhar(fila.proximo(), "morreu")
        assert fila.proximo().id == segundo.id


class TestPersistencia:
    def test_fila_sobrevive_ao_reinicio(self, tmp_path):
        """Evento de CRM perdido e negocio que nao avancou."""
        caminho = tmp_path / "fila.json"
        primeira = Fila(persistencia=caminho)
        primeira.enfileirar(evento(entidade_id="1042"))
        primeira.enfileirar(evento(entidade_id="1043"))

        segunda = Fila(persistencia=caminho)
        assert segunda.pendentes() == 2

    def test_conclusao_e_persistida(self, tmp_path):
        caminho = tmp_path / "fila.json"
        fila = Fila(persistencia=caminho)
        fila.enfileirar(evento())
        fila.concluir(fila.proximo())

        assert Fila(persistencia=caminho).pendentes() == 0

    def test_arquivo_corrompido_comeca_vazio_em_vez_de_derrubar(self, tmp_path):
        caminho = tmp_path / "fila.json"
        caminho.write_text("{ isso nao e json", encoding="utf-8")
        assert Fila(persistencia=caminho).pendentes() == 0

    def test_tentativas_sao_persistidas(self, tmp_path):
        caminho = tmp_path / "fila.json"
        fila = Fila(persistencia=caminho, max_tentativas=5)
        fila.enfileirar(evento())
        fila.falhar(fila.proximo(), "erro")

        restaurada = Fila(persistencia=caminho)
        assert next(iter(restaurada.drenar())).tentativas == 1
