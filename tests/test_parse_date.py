"""Conversão das datas de DADOS-GERAIS (o Lattes envia DDMMAAAA, não DD/MM/AAAA).

Execução: uv run --project "E:\\Projetos\\programacao\\lattes_extrator" python -u tests\\test_parse_date.py
"""

from datetime import date

from extratorlattes.lattes import Lattes


def test_parse_date_aceita_ddmmaaaa_e_barras():
    conv = Lattes._parse_date
    assert conv(None, '18111999') == date(1999, 11, 18)
    assert conv(None, '06111970') == date(1970, 11, 6)
    assert conv(None, '18/11/1999') == date(1999, 11, 18)
    assert conv(None, ' 29121971 ') == date(1971, 12, 29)


def test_parse_date_vazio_ou_invalido_vira_none():
    conv = Lattes._parse_date
    assert conv(None, None) is None
    assert conv(None, '') is None
    assert conv(None, '31022000') is None  # 31/02 não existe
    assert conv(None, 'abc') is None


if __name__ == '__main__':
    test_parse_date_aceita_ddmmaaaa_e_barras()
    test_parse_date_vazio_ou_invalido_vira_none()
    print('OK')
