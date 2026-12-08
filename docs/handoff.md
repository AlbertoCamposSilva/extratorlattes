# Handoff — extratorlattes

- **Estado na migracao:** Ativo (migrado em 28/11/2026 na reestruturacao de `E:\Projetos`)
- **Pendencias imediatas:** Validar `.venv` (`uv sync` se aplicavel) e revisar caminhos de scripts no novo diretorio.

## Migracao de Workspace (28/11/2026)
- **Caminho anterior:** `E:\Projetos\CNPq\importantes\extratorlattes`
- **Novo caminho:** `E:\Projetos\programacao\extratorlattes`
- **Perfil:** `programacao`
- **Ultimo commit Git registrado:** `237feac 2026-10-27 16:18:15 -0300 Troca pytz por datetime.timezone.utc (biblioteca padrão)`
- **Comando base de execucao:** `uv run --project "E:\Projetos\programacao\extratorlattes" python "<script>"`
- **Observacoes:** Biblioteca Python; possui pyproject.toml e uv.lock

## LattesDownloader: resolucao do ID interno (corrigida)
- **Problema:** `get_id_interno()` lia `?id=` do redirecionamento de `lattes.cnpq.br`, que deixou de existir; todo download falhava na etapa 1.
- **Correcao:** `get_id_interno()` consulta `GET /buscacv/rest/espelhocurriculo/<16 digitos>` e le `cod_rh_cript_s`. 404 = CV inexistente/oculto. Sem login necessario para obter o K.
- **Removido:** `_resolver_id_interno_buscacv()` (busca simplificada retornava HTTP 409).
- **Validado (ponta a ponta, `get_zip_from_REST`):** CVs 8721994758453503 e 7281587998425548 baixados com CPF/DATA-NASCIMENTO presentes (versao restrita via login interno).

## Coluna `lattes_dados_gerais.versao_cv` (04/12/2026)
- **O que mudou:** `lattes.py` (`Lattes.get_dados_gerais`) passou a preencher `versao_cv` em `lattes_dados_gerais`: `'privada'` se o `DADOS-GERAIS` do CV tem alguma das chaves `@CPF`, `@SEXO` ou `@RACA-OU-COR` (mesmo vazia), senão `'publica'`. `Indicadores.get_dados_gerais` delega ao `Lattes`, então herda o campo; `indicadores.py` não foi alterado.
- **Esquema:** `schema.py` (`constroi_tabelas`) cria `versao_cv VARCHAR` com `COMMENT ON COLUMN`. No banco do CNPq a coluna já existe (`text`).
- **Registros antigos:** `versao_cv` NULL = não confirmado. 1.283.283 linhas marcadas `privada` por backfill em 04/12/2026 (onde `sexo`, `cpf` ou `raca_cor` não é vazio); ~8,58 M seguem NULL e passam a `privada`/`publica` quando o CV for baixado de novo.
- **Uso:** `LattesDownloader(modo_versao='exigir_restrito')` só aceita a versão privada. O lote `lattes_atualizacao_lote` usa isso e seleciona pendentes por `versao_cv` (ver o `docs/handoff.md` dele).
- `lattesweb.py` não foi tocado por mim; as alterações nele são do usuário.

## Datas de DADOS-GERAIS no formato DDMMAAAA (07/12/2026)
- **Defeito:** o Lattes envia `@DATA-NASCIMENTO`, `@DATA-DE-EMISSAO` e `@DATA-FALECIMENTO` como `DDMMAAAA` (ex.: `18111999`), mas `Lattes._parse_date` (`lattes.py`) esperava `DD/MM/AAAA`. Resultado: `data_nascimento`, `data_emissao_identidade` e `data_falecimento` ficaram NULL em `lattes_dados_gerais` para todos os CVs carregados pelo pacote.
- **Correção:** `_parse_date` aceita `DDMMAAAA` e `DD/MM/AAAA` (valor vazio/inválido continua devolvendo `None`). `Indicadores` herda a correção. Teste: `tests/test_parse_date.py` (`uv run --project "E:\Projetos\programacao\lattes_extrator" python -u tests\test_parse_date.py`). Conferido com o JSON real de 5 CVs.
- **Correção dos registros antigos:** `E:\Programas\logs_lattes\varredura_datas_dados_gerais.py` preenche as três colunas a partir de `lattes_json` (a tabela `lattes_xml` não existe mais, removida em 10/2026). 100 fatias por prefixo de `id_lattes`, commit por fatia, `VACUUM` a cada 10, só preenche coluna NULL (idempotente). Só cerca de 14% dos CVs (os de versão privada) trazem `@DATA-NASCIMENTO`; os públicos continuam NULL. Rodando desde 07/12/2026 17:09; ~3 min por fatia (≈5 h no total); log em `E:\Programas\logs_lattes\varredura_datas_*.log`. Fatia 00 conferida (`01071989` → 1989-07-01).

### Resultado da varredura (08/12/2026)
- **Execucao:** 1.419.892 linhas atualizadas em 238 min, 100 fatias, sem erro.
- **Estado de `lattes_dados_gerais` (9.866.477 linhas):**
  - `data_nascimento` preenchida em 1.419.354 linhas.
  - `data_emissao_identidade` preenchida em 1.381.072 linhas.
  - `data_falecimento` preenchida em 19 linhas.
  - 1.419.970 CVs privados; 640 sem `data_nascimento`.
- **Faixa de `data_nascimento`:** de 1899-12-30 a 2015-02-20. A data 1899-12-30 parece sentinela (valor padrao de data zerada); nao investigado.
- **WAL:** `pg_wal` subiu de 704 MB para 2.672 MB.
