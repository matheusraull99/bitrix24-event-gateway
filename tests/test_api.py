"""Testes do endpoint de eventos e do worker."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from gateway.api import Metricas, TokenInvalido, Worker, criar_app, montar_evento, validar_token
from gateway.fila import Fila

TOKEN = "token-do-app"


@pytest.fixture
def fila() -> Fila:
    return Fila(janela_dedupe=0)


@pytest.fixture
def metricas() -> Metricas:
    return Metricas()


@pytest.fixture
def cliente(fila, metricas) -> TestClient:
    return TestClient(criar_app(fila, TOKEN, metricas))


def evento_form(deal_id="1042", tipo="ONCRMDEALUPDATE", token=TOKEN) -> dict[str, str]:
    """Formulário no formato exato que o Bitrix envia."""
    return {
        "event": tipo,
        "data[FIELDS][ID]": deal_id,
        "ts": "1789200000",
        "auth[application_token]": token,
        "auth[domain]": "portal.bitrix24.com.br",
    }


class TestValidarToken:
    def test_token_correto(self):
        validar_token(TOKEN, TOKEN)  # nao levanta

    def test_token_errado(self):
        with pytest.raises(TokenInvalido, match="nao confere"):
            validar_token("outro", TOKEN)

    def test_token_ausente(self):
        with pytest.raises(TokenInvalido, match="sem application_token"):
            validar_token("", TOKEN)

    def test_servidor_sem_token_configurado(self):
        """Nao configurar nao pode virar 'aceita tudo'."""
        with pytest.raises(TokenInvalido, match="nao configurado"):
            validar_token(TOKEN, "")

    def test_tokens_de_tamanhos_diferentes(self):
        """O hash iguala o comprimento antes de comparar."""
        with pytest.raises(TokenInvalido):
            validar_token("a", "a" * 64)


class TestMontarEvento:
    def test_le_o_formato_de_array_do_php(self):
        evento = montar_evento(evento_form(), agora=1000.0)
        assert evento.tipo == "ONCRMDEALUPDATE"
        assert evento.entidade == "deal"
        assert evento.entidade_id == "1042"

    def test_evento_desconhecido_levanta(self):
        with pytest.raises(ValueError, match="nao tratado"):
            montar_evento({"event": "ONALGONOVO"}, agora=1000.0)

    def test_evento_sem_id_levanta(self):
        with pytest.raises(ValueError, match="sem ID"):
            montar_evento({"event": "ONCRMDEALUPDATE"}, agora=1000.0)


class TestEndpoint:
    def test_evento_valido_e_enfileirado(self, cliente, fila):
        resposta = cliente.post("/eventos", data=evento_form())
        assert resposta.status_code == 202
        assert resposta.json()["resultado"] == "enfileirado"
        assert fila.pendentes() == 1

    def test_recebe_formulario_e_nao_json(self, cliente, fila):
        """`await request.json()` levantaria e o portal reenviaria pra sempre."""
        resposta = cliente.post(
            "/eventos",
            content="event=ONCRMDEALUPDATE&data%5BFIELDS%5D%5BID%5D=1042"
            f"&auth%5Bapplication_token%5D={TOKEN}",
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        assert resposta.status_code == 202
        assert fila.pendentes() == 1

    def test_token_errado_e_401_e_nao_enfileira(self, cliente, fila, metricas):
        resposta = cliente.post("/eventos", data=evento_form(token="errado"))
        assert resposta.status_code == 401
        assert fila.pendentes() == 0
        assert metricas.recusados == 1

    def test_evento_desconhecido_responde_202(self, cliente, metricas):
        """4xx faria o portal reenviar um evento que nunca sera tratado."""
        resposta = cliente.post("/eventos", data={**evento_form(), "event": "ONALGONOVO"})
        assert resposta.status_code == 202
        assert metricas.ignorados == 1

    def test_duplicado_e_reportado(self, metricas):
        fila = Fila(janela_dedupe=60)
        cliente = TestClient(criar_app(fila, TOKEN, metricas))
        cliente.post("/eventos", data=evento_form())
        resposta = cliente.post("/eventos", data=evento_form())
        assert resposta.json()["resultado"] == "duplicado"
        assert metricas.duplicados == 1

    def test_metricas_e_saude(self, cliente):
        cliente.post("/eventos", data=evento_form())
        assert cliente.get("/saude").json()["pendentes"] == 1
        assert cliente.get("/metricas").json()["recebidos"] == 1


class TestWorker:
    def test_processa_e_conclui(self, fila, metricas):
        processados = []
        worker = Worker(fila, processados.append, metricas=metricas)
        fila.enfileirar(montar_evento(evento_form(), agora=1000.0))

        assert worker.passo()
        assert len(processados) == 1
        assert fila.pendentes() == 0
        assert metricas.processados == 1

    def test_fila_vazia_devolve_false(self, fila):
        assert not Worker(fila, lambda e: None).passo()

    def test_erro_no_processamento_nao_para_a_fila(self, fila, metricas):
        def explode(_):
            raise RuntimeError("portal fora")

        worker = Worker(fila, explode, metricas=metricas)
        fila.enfileirar(montar_evento(evento_form(), agora=1000.0))

        assert worker.passo(), "o passo completa mesmo com erro"
        assert metricas.falhados == 1
        assert fila.pendentes() == 1, "o evento continua para nova tentativa"

    def test_evento_teimoso_vai_para_carta_morta(self, metricas, tmp_path):
        fila = Fila(carta_morta=tmp_path / "dlq.jsonl", max_tentativas=2, janela_dedupe=0)
        worker = Worker(fila, lambda e: (_ for _ in ()).throw(RuntimeError("x")),
                        metricas=metricas)
        fila.enfileirar(montar_evento(evento_form(), agora=1000.0))

        worker.passo()
        worker.passo()

        assert metricas.carta_morta == 1
        assert fila.pendentes() == 0
