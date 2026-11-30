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
