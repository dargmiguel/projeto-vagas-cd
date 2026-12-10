# 🎯 Data Engine para Matching de Vagas e Currículos

![Python](https://img.shields.io/badge/Python-3.13%2B-blue?style=for-the-badge&logo=python&logoColor=white)
![Polars](https://img.shields.io/badge/Polars-Fast%20Data-orange?style=for-the-badge&logo=polars&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-ACID-blue?style=for-the-badge&logo=databricks&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-Neon_Cloud-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![Prefect](https://img.shields.io/badge/Prefect-Orchestration-000000?style=for-the-badge&logo=prefect&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Container-2496ED?style=for-the-badge&logo=docker&logoColor=white)

## 📌 O Problema de Negócio

Em recrutamento de tecnologia, a triagem manual de vagas e currículos em plataformas de contratação é lenta devido ao grande volume de textos não estruturados e poluídos com tags HTML.

Este projeto coleta vagas diárias de tecnologia, normaliza as fontes em Delta Lake e sincroniza vagas ativas com o banco Neon. A base alimenta o Vaga Perfeita, que busca e ranqueia vagas pelas habilidades extraídas do currículo.

* **Objetivo principal:** reduzir o tempo de triagem com ingestão diária, descrições completas para busca textual e retenção máxima de sete dias no banco de vagas.

---

## 🔍 Amostra do Dado Processado (Gold Layer)

Abaixo está um exemplo de vaga processada na camada analítica (`dim_vagas`), já limpa de ruídos textuais e com enriquecimento de metadados:

```json
{
  "vaga_id": "9382104",
  "titulo": "Pessoa Cientista de Dados Sênior",
  "descricao_limpa": "Venha fazer parte do nosso time de dados...",
  "empresa": "TechCorp S.A.",
  "localizacao": "São Paulo, SP",
  "modalidade": "híbrido",
  "nivel": 4,
  "area_principal": "dados",
  "is_tech": true,
  "data_expiracao": "2024-04-01",
  "data_publicacao": "2024-03-01T10:00:00.000000Z",
  "ano_publicacao": 2024,
  "mes_publicacao": 3,
  "url": "https://techcorp.gupy.io/jobs/9382104",
  "skills_tech": ["python", "machine learning", "sql", "spark", "aws"],
  "skills_soft": ["comunicação", "liderança"]
}
```

---

## 📊 Dashboard de Monitoramento (Prévia)

Interface construída para acompanhar o volume de processamento de vagas por região e monitorar as habilidades mais requisitadas pelo mercado de tecnologia:

<p align="center">
  <img src="https://github.com/user-attachments/assets/06c09983-f129-4d49-8ca6-a2ef574d93d5" alt="Dashboard Streamlit" width="900">
</p>

---

## 🏗️ Arquitetura de Dados

O projeto combina uma **arquitetura medalhão** para estruturação do Data Lake local com um fluxo de sincronização contínua para um banco relacional em nuvem.

```mermaid
graph TD
    A[Gupy API] --> B[(Bronze Delta)]
    B -->|Normalize, classify, deduplicate| E[(Silver Delta)]
    E -->|Consolidate Gupy| F[(Gold Delta)]
    F -->|Daily UPSERT + expiry cleanup| G[(Neon PostgreSQL)]
    G -->|Full-text search on title + full description| H[tsvector + GIN]
    H --> I[Vaga Perfeita matching]
```

### Detalhamento das Camadas do Pipeline

* **🥉 Bronze (Ingestão):** A Gupy é a única fonte ativa. Ela coleta todas as vagas publicadas, paginando a API em blocos de 100, sem filtrar por título ou termo. A classificação de área, senioridade e skills acontece depois, na camada Silver.
* **🥈 Silver (Deduplicação & Enriquecimento):** Processamento em lote de alto desempenho usando **Polars**. Removemos tags HTML das descrições e normalizamos o texto. O pipeline aplica regras de negócio para:
  * **Classificação de Áreas:** Mapeia a vaga entre 10 áreas de tecnologia (dados, backend, frontend, mobile, devops, fullstack, produto, design, qa, seguranca) com um sistema de pontuação por termos (Peso 3 para o título da vaga, Peso 1 para a descrição). Caso a vaga não possua termos específicos ou habilidades técnicas correspondentes, é classificada como "geral".
  * **Extração de Habilidades:** Regex estruturados mapeiam palavras-chave de hard e soft skills com limites de palavra (`\b`) para evitar marcações incorretas (como capturar "R" a partir de termos no meio de palavras).
  * **Mapeamento de Nível:** Padronização de senioridade de 1 (Estágio) a 5 (Lead).
* **🥇 Gold (Modelagem Dimensional):** Organização do storage local Delta Lake em tabelas de consumo:
  * `dim_vagas`: Dimensão principal de vagas higienizadas e prontas para uso.
  * `agg_skills_monitor`: Monitor temporal das habilidades mais requisitadas por área e senioridade.
  * `agg_market_trends`: Séries temporais de vagas e empresas agrupadas por mês, área e nível.

### Sincronização Cloud (Neon Postgres Sync)
Para alimentar consultas downstream instantâneas de motores de IA ou serviços web, o script `sync_to_neon.py` processa incrementos da camada Gold e sincroniza com o banco **PostgreSQL da Neon Cloud**:
* **Idempotência via Bulk Upsert:** Transição de dados estruturada em blocos de 1.000 linhas via dialeto PostgreSQL `ON CONFLICT DO UPDATE` do SQLAlchemy.
* **Busca Textual Acelerada (FTS):** Criação de uma coluna gerada indexada do tipo `tsvector` (`ts_vector`) que combina o título da vaga (Peso A) e o texto da descrição (Peso B). O suporte de um índice **GIN** viabiliza consultas textuais em milissegundos sem custos de ferramentas de busca adicionais.

* **Retenção ativa:** cada vaga expira na data de encerramento da fonte, se anterior; caso contrário, no máximo sete dias após a publicação ou a primeira coleta. Além disso, a sincronização diária do GitHub Actions remove do Neon toda vaga publicada há mais de 10 dias ou de fonte diferente da Gupy, mesmo que a fonte informe uma data de encerramento futura. Após remoções, a rotina executa `VACUUM FULL vagas` para devolver o espaço ao disco, mantendo a busca e o índice GIN focados no conjunto ativo.

---

## 🛠️ Decisões de Arquitetura & Trade-offs Reais

### 1. Polars vs. PySpark vs. Pandas (Para volumes de médio porte)
* **Por que Polars?** O PySpark exige infraestrutura JVM robusta, apresenta um carregamento inicial lento e é desnecessário para volumes locais de até alguns gigabytes (Medium Data). O Pandas consome muita memória devido à cópia excessiva de objetos em memória física e executa em thread única por padrão. O Polars, escrito em Rust, executa paralelismo imediato, otimiza filtros antes do processamento (Lazy execution) e opera com uso de RAM extremamente enxuto.
* **O Trade-off:** O ecossistema do Polars tem menos conectores de banco nativos integrados do que o Pandas clássico. A sintaxe de expressão exige adaptação inicial por não utilizar índices implícitos nas tabelas.

### 2. Delta Lake (via delta-rs) vs. Parquet Puro vs. SQLite Local
* **Por que Delta Lake?** Arquivos Parquet puros não oferecem transações ACID locais; uma falha de pipeline no meio de uma gravação causa arquivos inválidos ou duplicidade difícil de auditar. SQLite lida mal com colunas complexas aninhadas (como listas de tecnologias) e degrada o desempenho sob escrita em lote. O Delta Lake entrega propriedades ACID locais por meio de logs transacionais em arquivos JSON leves, além de prover controle de histórico de versões (Time Travel) sem depender do ecossistema do Apache Spark.
* **Os Trade-offs Comparativos:**
  * *Frente ao Parquet Puro:* Ganhamos confiabilidade ACID e Time Travel, mas sacrificamos simplicidade de armazenamento e consumo de disco. O Delta gera múltiplos metadados JSON e retém arquivos históricos de transações anteriores. Sem rotinas periódicas de compactação (`optimize`) e limpeza (`vacuum`), a proliferação de arquivos pequenos degrada a performance de leitura do Polars.
  * *Frente ao SQLite Local:* O SQLite entregaria atualizações e deletes de linha única de forma barata e transacional, sem manutenção de arquivos temporários. No entanto, perderíamos o suporte nativo a tipos complexos aninhados (como as colunas do tipo `List` do Polars/Parquet para skills), o particionamento físico em diretórios por ano/mês e o desempenho analítico em lote do Polars, que lê dados colunares de forma paralela e paralisa o pipeline local em milissegundos.

### 3. Gateway Pydantic V2 vs. Ingestão Direta Sem Validação
* **Por que Pydantic?** A API de origem sofre alterações frequentes que corrompem transformações posteriores. Aplicar validação rigorosa na entrada (Bronze) evita a propagação de sujeira no Data Lake de forma precoce, forçando padrões e detectando campos nulos intoleráveis imediatamente.
* **O Trade-off:** Se a API de origem mudar um tipo de dado de forma sutil, a validação rigorosa causará a falha imediata da ingestão ou o descarte do registro até que a tipagem do schema da aplicação seja atualizada. Isso adiciona manutenção contínua aos contratos.

### 4. PostgreSQL FTS (GIN) vs. Motores Dedicados (Elasticsearch) vs. Algoritmos Locais (BM25) vs. Vetores (Embeddings)
* **Por que PostgreSQL FTS?** Para resolver a busca e o matchmaking de vagas, as principais alternativas arquiteturais envolvem trade-offs complexos:
  * *Motores Dedicados (Elasticsearch / OpenSearch):* Referência na indústria para buscas textuais rápidas com relevância refinada (BM25 nativo), mas exigem infraestrutura dedicada na nuvem, adicionam custos fixos e complexidade operacional para manter a sincronização de dados (CDC) e latência de indexação.
  * *Algoritmos Locais na Aplicação (BM25 em Python):* Excelente para pontuação estatística simples, mas rodam em memória RAM na aplicação, necessitam carregar e serializar todo o corpus de vagas em disco e impossibilitam filtros combinados indexados diretos (ex: filtrar por localidade e senioridade junto com a pontuação de texto) de forma performática.
  * *Bancos de Vetores (pgvector / Qdrant com embeddings):* Excelente para capturar sinônimos e o contexto da vaga de forma semântica, mas possuem alto custo operacional com APIs de embedding, latência de processamento e falham na busca de correspondência exata por palavras-chave cruciais (como a linguagem "R", trazendo falsos positivos de outras linguagens similares pelo contexto semântico).
  
  Escolher o **PostgreSQL FTS com índice GIN** unifica a persistência de dados estruturados e a capacidade de busca textual de alta performance em menos de 10ms a custo zero na nuvem, permitindo que a aplicação faça queries relacionais textuais combinadas de forma direta.
* **O Trade-off:** Embora seja extremamente rápido e prático, o FTS do Postgres baseado em lematização (stemming) perde o algoritmo estatístico refinado de relevância probabilística (TF-IDF / BM25) para ordenação fina de correspondência pura, além de exigir o cadastro de dicionários customizados caso queiramos associar sinônimos específicos (ex: relacionar de forma implícita "desenvolvedor de software" com "coder programador").

### 5. Serverless Local (GitHub Actions) vs. Orquestração Persistente (VM + Airflow/Prefect)
* **Por que Serverless local?** Subir e manter VMs persistentes apenas para rodar execuções pontuais com agendadores pesados consome recursos e gera gastos fixos com servidores. O arquivo `run_pipeline.py` foi desenhado de forma serverless, rodando ponta a ponta de forma gratuita no GitHub Actions em poucos segundos e gravando dados direto na nuvem.
* **O Trade-off:** Perde-se o acompanhamento visual nativo das execuções que orquestradores de fluxo ricos oferecem. Como alternativa viável de infraestrutura de desenvolvimento, o projeto disponibiliza uma configuração orquestrada local baseada em Prefect (`medallion_pipeline.py`) com Docker Compose para ambientes de homologação.

O workflow do GitHub Actions executa diariamente às 11:00 UTC (08:00 no Rio). `INTERVAL_PIPELINE` controla apenas a execução local do Prefect; não altera o cron do GitHub.

---

## ⚙️ Instalação e Execução

### Pré-requisitos
* Python 3.13 ou superior instalado localmente.
* Gerenciador de pacotes **uv** instalado.
* Docker e Docker Compose instalados (caso utilize a orquestração via Prefect).

### Execução Local Rápida

1. **Clone o repositório:**
   ```bash
   git clone https://github.com/dargmiguel/projeto-vagas-cd.git
   cd projeto-vagas-cd
   ```

2. **Configure suas Variáveis de Ambiente:**
   Crie um arquivo `.env` na raiz do projeto:
   ```env
   GUPY_API=https://portal.gupy.io/api/job-search/jobs
   INTERVAL_PIPELINE=1800
   DATA_PATH=data
   NEON_DATABASE_URL=postgresql://usuario:senha@ep-nome-banco.us-east-2.aws.neon.tech/neondb?sslmode=require
   ```

   O coletor usa a API pública de busca da Gupy. Se `GUPY_API` já estiver definido no ambiente do processo, ele prevalece sobre o valor do `.env`; no GitHub Actions, atualize também o Secret `GUPY_API`.

3. **Sincronize Dependências e Rode os Testes via `uv`:**
   ```bash
   uv sync
   uv run pytest
   ```

4. **Inicie o Pipeline Completo:**
   Execute todo o fluxo da arquitetura medallion local e sincronização na nuvem com um comando único:
   ```bash
   uv run run_pipeline.py --mode auto
   ```
   * *`auto`:* Modo inteligente baseado em checkpoints anteriores.
   * *`full`:* Força a carga completa do histórico.
   * *`incremental`:* Coleta apenas vagas novas geradas a partir do último checkpoint.

---

## 📅 Execução com Orquestrador (Prefect + Docker)

Para monitoramento e execução agendada e persistente:

1. **Suba os Serviços Contêinerizados:**
   ```bash
   docker-compose up -d --build
   ```
   * `prefect-server`: Dashboard administrativa na porta `4200`.
   * `vagas_etl_worker`: Worker local ouvindo a fila de deploys do Prefect.

2. **Acompanhe Visualmente:**
   Acesse a dashboard do Prefect abrindo seu navegador em:
   👉 [http://localhost:4200](http://localhost:4200)

---

## 🚀 Consumo Analítico dos Dados Locais

Você pode consumir as tabelas analíticas Delta Lake locais em Python de maneira otimizada utilizando expressões Lazy do Polars:

```python
import polars as pl

# Leitura instantânea e otimizada da Gold Layer local
df_dim_vagas = pl.scan_delta("data/gold_delta/dim_vagas")
df_skills = pl.scan_delta("data/gold_delta/agg_skills_monitor")

# Exemplo de filtragem veloz em tempo de execução
vagas_dados_hibridas = (
    df_dim_vagas
    .filter((pl.col("area_principal") == "dados") & (pl.col("modalidade") == "híbrido"))
    .collect()
)

print(vagas_dados_hibridas.head())
```

### 📋 Tabela de Schema da `dim_vagas` (Gold)

| Coluna | Tipo | Descrição |
|:---|:---|:---|
| `vaga_id` | String | PK. ID único da vaga |
| `titulo` | String | Cargo limpo e padronizado |
| `descricao_limpa` | String | Texto limpo (sem HTML e ruídos) |
| `empresa` | String | Empresa contratante |
| `localizacao` | String | Cidade/Estado |
| `modalidade` | String | remoto, híbrido ou presencial |
| `nivel` | Int8 | Senioridade (1 a 5) |
| `area_principal` | String | Stack dominante (ex: backend, dados) |
| `data_publicacao` | Datetime | Data exata da publicação |
| `skills_tech` | List[String] | Array de tecnologias identificadas |
| `skills_soft` | List[String] | Array de competências comportamentais |

---

## 📂 Estrutura do Projeto

```text
projeto-vagas-cd/
├── src/
│   ├── bronze/     # Ingestão raw via requests, validação Pydantic V2 e checkpoints
│   ├── silver/     # Limpeza, deduplicação, pontuação de área, regex de skills e nível
│   ├── gold/       # Modelagem das dimensões e agregados analíticos
│   └── utils/      # Helpers globais e gerenciador de checkpoints Delta
├── flows/          # Definição e scheduling de workflows via Prefect 3.x
├── tests/          # Cobertura completa de testes automatizados com pytest
├── scripts/        # Conector para sincronização e bulk upsert para o Neon Postgres Cloud
├── run_pipeline.py # Script orquestrador modular para execução serverless/local
├── docker-compose.yaml
└── pyproject.toml  # Fixação de pacotes e dependências com gerenciador uv
```

---

## 🔬 Engenharia de Dados Aplicada (Destaques Técnicos)

* **Idempotência Garantida:** Substituição de dados duplicados por meio da função `unique` combinada ao commit log do Delta Lake local e UPSERTs controlados no banco relacional via chave primária `vaga_id`.
* **Mapeamento Resiliente de APIs:** O scraper incremental interrompe chamadas ao identificar repetidamente registros salvos em checkpoints, reduzindo o tráfego de rede desnecessário e protegendo o pipeline contra rate limits.
* **Garantias ACID Locais:** O uso do Delta Lake remove a necessidade de bancos relacionais volumosos no ambiente de execução do pipeline local, permitindo transações consistentes em disco.
* **Coesão e Qualidade via Testes:** Suíte de testes unitários que valida de forma isolada parsers, limites de regex de skills, lógica de classificação de áreas e manipulação de checkpoints.
