
# Customer Lifecycle Analytics (CLA) para e-commerce de cosméticos  
<img src="./img/capa_readme.avif" />  

![Analise de dados](https://img.shields.io/badge/Engenharia/Analise_de_dados-Ingestão/Tratamento/Transformação-C0C0C0?style=for-the-badge)
![Medallion Architecture](https://img.shields.io/badge/Medallion_Architecture-Bronze/Silver/Gold-C0C0C0?style=for-the-badge)
![Python](https://img.shields.io/badge/Python-14746f?style=for-the-badge&logo=python&logoColor=white)
![POETRY](https://img.shields.io/badge/POETRY-358f80?style=for-the-badge&logo=FASTAPI&logoColor=white)
![DuckDB](https://img.shields.io/badge/Duckdb-086375?style=for-the-badge&logo=Duckdb&logoColor=yellow)
![SQLITE](https://img.shields.io/badge/Sqlite-cc5803?style=for-the-badge&logo=sqlite&logoColor=white)
![Apache Parquet](https://img.shields.io/badge/Apache_Parquet-E95420?style=for-the-badge)
![FastAPI](https://img.shields.io/badge/fastapi-248277?style=for-the-badge&logo=FASTAPI&logoColor=white)
![Power BI](https://img.shields.io/badge/Power_BI-580c1f?style=for-the-badge&logo=powerbi&logoColor=black)
![FIGMA](https://img.shields.io/badge/FIGMA-a47e1b?style=for-the-badge&logo=Figma&logoColor=white)

Conteúdo
- [Customer Lifecycle Analytics (CLA) para e-commerce de cosméticos](#customer-lifecycle-analytics-cla-para-e-commerce-de-cosméticos)
- [🎯OBJETIVO](#objetivo)
- [🧱 STACK](#-stack)
- [🗳️ PROCESSO](#️-processo)
  - [Pré-projeto](#pré-projeto)
  - [1 - Entendimento do negócio](#1---entendimento-do-negócio)
  - [2 - Coleta e Entendimento dos Dados](#2---coleta-e-entendimento-dos-dados)
  - [3 - Preparação dos dados](#3---preparação-dos-dados)
  - [4 - Modelagem dimensional](#4---modelagem-dimensional)
  - [5 - Construção do dashboard](#5---construção-do-dashboard)
  - [Overview da pipeline de dados](#overview-da-pipeline-de-dados)
- [🔎  INSIGHTS](#--insights)
- [🛠️  COMO EXECUTAR O PROJETO](#️--como-executar-o-projeto)
  - [Pré-requisitos](#pré-requisitos)
  - [Instalação e Configuração](#instalação-e-configuração)
  - [Ingestão dos dados (raw -\> bronze)](#ingestão-dos-dados-raw---bronze)
    - [5.1. Dados de vendas](#51-dados-de-vendas)
    - [5.2. Dados de navegação](#52-dados-de-navegação)
    - [5.3. Dados de marketing](#53-dados-de-marketing)
      - [5.3.1. Execução da APi de Marketing](#531-execução-da-api-de-marketing)
      - [5.3.2. Executar o programa de ingestão de dados de marketing](#532-executar-o-programa-de-ingestão-de-dados-de-marketing)
  - [Exploração (EDA)](#exploração-eda)
  - [Tratamento dos dados (bronze -\> prata)](#tratamento-dos-dados-bronze---prata)
  - [Tratamento dos dados (prata -\> ouro)](#tratamento-dos-dados-prata---ouro)
- [📞CONTATO:](#contato)


# 🎯OBJETIVO 

Trata-se de projeto de análise do tipo CLA (Customer Lyfeclycle Analisys) executado sobre uma base de dados de operação de e-commerce de uma empresa fictícia de cosméticos chamada Omnibox. 

Este projeto foi criado como parte do meu portfólio de análise de dados com o objetivo de demonstrar minhas habilidades nos seguintes pontos: 
- _Domínio do entendimento do problema, planejamento da análise e organização das atividades_
- _Trabalho com fontes e formatos de dados variados: csv, json/jsonl (API), DB relacional (SQL) e parquet_ 
- _Habilidade de trabalho com grandes volumes de dados_ 
- _Domínio de técnicas de engenharia, ingestão, tratamento e transformação de dados_
- _Programação avançada em Python/SQL e versionamento profissional com git_
- _Desenvolvimento de dashboard no PowerBI com design 'premium_' 
- _Apuração e apresentação de insights e storytelling baseado nos dados_

# 🧱 STACK 
**Metodologias:** CRISP-DM, Meddalion arquitechture, RFM, LTV, COHORT, CAC, CHURN  
**Programação:** Python, SQL e DAX.  
**Formatos de dados:** - Relacional (SQLITE), JSON/JSONL, Parquet.    
**Apresentação:** Power BI  
**Outras ferramentas:** Jupyter Notebook, Poetry, FastAPI, FIGMA.  

# 🗳️ PROCESSO 
Toda a análise e estruturação foi feita com base no método CRISP-DM adaptado para análise de dados. 

## Pré-projeto  

A solicitação da área usuária com as perguntas a serem respondidas pela ánálise estão detalhadas no link abaixo:  
[Solicitação do cliente e planejamento prévio das atividades](./docs/readme/solicitacao_plano.md)

## 1 - Entendimento do negócio 
Nesta fase procuro compreender profundamente o problema, os objetivos estratégicos da empresa e as necessidades dos stakeholders antes de iniciar qualquer análise de dados, definindo quais resultados são esperados, quais métricas indicarão sucesso, quais restrições existem no projeto e como a solução de dados poderá gerar valor para o negócio, garantindo que todo o trabalho analítico esteja alinhado às metas organizacionais e à tomada de decisão.  
Apuro que a necessidade neste momento é de uma auditoria estratégica retrospectiva referente a 24 meses de operação, um estudo que nunca feito na empresa, e não de um dashboard de acompanhamento diário/mensal, embora possa servir de base para um projeto de monitoria futuramente.   
Há um consenso também de que o estudo deverá ser apresentado tendo em vista 3 pontos de vista diferentes do negócio, cada um com seus respectivos indicadores:
- 1  - Marketing  
	- Valor investido em ações de marketing
	- Percentual de CAC (Custo de aquisiçao de clintes)
	- Valor do retorno do investimento em faturamento (em até 6 meses)  
	- Valor do retorno do investimento em lucro (em até 6 meses)  
	- Receita gerada a cada R$ 1 gasto em publicidade (ROAS)
	- Tempo de payback (em meses e dias) 
  - Evolução acumulada de investimento vs lucro
  - Comparativo por canal
  - Resultado financeiro por canal
- 2 - Retenção de clientes 
	- Quantidade de clientes adquiridos 
	- Quantidade de clientes novos
	- Quantidade de clientes ativos (90 dias) 
	- Percentual de retenção
  - Ticket médio
  - Distribuição por perfil
  - Evolução de recorrentes
  - Receita por perfil
	- Percentual de Churn (em risco de abandono)
- 3 - Navegação no site
	- Qtde de visitas ao site
  - Funil de navegação/conversão 
	- Percentual de convesão de visitas em visualizações
	- Percentual de convesão de visualização em Carrinho
	- Percentual de convesão de carrinho em Checkout
	- Percentual de convesão em compras
  - Evolução mensal da conversão
  - Perda financeira por abandono

Detalhes sobre como foi feito este processo estão neste link:  [CRISP-DM_Etapa1](./docs/readme/processo_CRISP-DM-Etapa1.md)

## 2 - Coleta e Entendimento dos Dados 
Nesta etapa reuno os dados necessários para o projeto e realizo uma análise inicial para compreender sua estrutura, qualidade, padrões, inconsistências e relevância para o problema de negócio, identificando possíveis limitações, valores ausentes, erros, tendências e relações entre as variáveis, de forma a garantir que os dados disponíveis sejam adequados para suportar as análises e decisões previstas no projeto.  
Obtenho o acesso aos dados e documentações junto á equipe de engenharia e crio o material que vai resumir o ententimento (dicionario de dados e o DER).  
Desenvolvo também os programas de ingestão a partir deste entendimento.  
Detalhes específicos deste processo estão neste link: [CRISP-DM_Etapa2](./docs/readme/processo_CRISP-DM-Etapa2.md)

## 3 - Preparação dos dados
Após a coleta e entendimento transformo os dados coletados em uma base estruturada, limpa e adequada para análise ou modelagem, realizando atividades como tratamento de valores ausentes, correção de inconsistências, padronização, integração de diferentes fontes, criação de novas variáveis e seleção dos dados relevantes, garantindo qualidade, confiabilidade e compatibilidade das informações para as próximas etapas do projeto.  
Detalhes específicos desta etapa do processo estão neste link: [CRISP-DM_Etapa3](./docs/readme/processo_CRISP-DM-Etapa3.md)

## 4 - Modelagem dimensional  
Em seguida estruturo os dados de forma organizada e otimizada para análise por meio da criacção de um modelo dimensional (star schema), definindo tabelas fato, dimensões, métricas e relacionamentos que facilitem consultas, análises e visualizações de desempenho do negócio, garantindo maior eficiência e clareza para a ferramenta de BI (Power BI).  
Detalhes específicos desta etapa do processo estão neste link: [CRISP-DM_Etapa4](./docs/readme/processo_CRISP-DM-Etapa4.md)

## 5 - Construção do dashboard 
Por último realizo construo o dashboard definido nas fases anteriores e valido a precisão, performance e confiabilidade e aderência aos objetivos do negócio junto aos stakeholders.  
Detalhes específicos desta etapa do processo estão neste link: [CRISP-DM_Etapa5](./docs/readme/processo_CRISP-DM-Etapa5.md)

O dashboard está estruturado em quatro visões estratégicas que permitem uma análise completa do funil de vendas e saúde do cliente:

1.  **Visão Executiva (Executive Summary):**  
Concentra os KPIs de alto nível (Faturamento, ROAS, Churn, CAC). Ideal para uma leitura rápida da saúde financeira e operacional.
<a href="https://app.powerbi.com/view?r=eyJrIjoiNGJhMGJjNWYtM2U1YS00NWJlLTkyZmYtYzQ5YjAwODg4MjY2IiwidCI6IjNmZDRlZDcxLWNmMDUtNDJmMS05Y2ZjLWQyNGI5ZGFjZjA3MyJ9" target="_blank">
  <img src="./img/Tela1_resumo_executivo.avif" alt="Resumo Executivo" />
</a>

2.  **Marketing & Performance:**  
   Focado na alocação de recursos por canal (Google, Facebook, Instagram, TikTok). Inclui métricas de eficiência como Payback e Retorno por Real Investido.
<a href="https://app.powerbi.com/view?r=eyJrIjoiNGJhMGJjNWYtM2U1YS00NWJlLTkyZmYtYzQ5YjAwODg4MjY2IiwidCI6IjNmZDRlZDcxLWNmMDUtNDJmMS05Y2ZjLWQyNGI5ZGFjZjA3MyJ9" target="_blank">
  <img src="./img/Tela2_Marketing.avif" />
</a>

3. **Retenção & CRM:**  
Utiliza segmentação RFM (Recência, Frequência e Valor) para classificar a base de clientes em perfis (Fiéis, Em Risco, Hibernando), permitindo estratégias de reativação direcionadas.
<a href="https://app.powerbi.com/view?r=eyJrIjoiNGJhMGJjNWYtM2U1YS00NWJlLTkyZmYtYzQ5YjAwODg4MjY2IiwidCI6IjNmZDRlZDcxLWNmMDUtNDJmMS05Y2ZjLWQyNGI5ZGFjZjA3MyJ9" target="_blank">
  <img src="./img/Tela3_Retencao.avif" />
</a>

4.  **Funil de Conversão:**  
   Analisa o comportamento do usuário desde a sessão inicial até o checkout final, identificando gargalos técnicos e de experiência de compra.
<a href="https://app.powerbi.com/view?r=eyJrIjoiNGJhMGJjNWYtM2U1YS00NWJlLTkyZmYtYzQ5YjAwODg4MjY2IiwidCI6IjNmZDRlZDcxLWNmMDUtNDJmMS05Y2ZjLWQyNGI5ZGFjZjA3MyJ9" target="_blank">
<img src="./img/Tela4_Conversao.avif" />  
</a>

[Link para a publicação do dashboard no Power BI Service)](https://app.powerbi.com/view?r=eyJrIjoiNGJhMGJjNWYtM2U1YS00NWJlLTkyZmYtYzQ5YjAwODg4MjY2IiwidCI6IjNmZDRlZDcxLWNmMDUtNDJmMS05Y2ZjLWQyNGI5ZGFjZjA3MyJ9)

## Overview da pipeline de dados
  - <img src="./img/cla_omnibox.drawio.avif" />

# 🔎  INSIGHTS
Pra finalizar, com o auxilio de especialistas das áreas especializadas em cada assunto (marketing, retencão e site),  elaboro um relatório com as observações de negócio obtidas através dos dados analisados: 
 
- Principais forças do negócio: 

 - ✅ Crescimento acelerado da base
 - ✅ Operação ainda rentável
 - ✅ Google muito forte
 - ✅ Ticket médio aumentando
 - ✅ Boa capacidade de aquisição

2 - Principais problemas

 - 🚨 Churn extremamente alto
 - 🚨 Dependência de mídia paga
 - 🚨 Queda de eficiência do mark- eting
 - 🚨 Conversão baixa no meio do funil
 - 🚨 Alto abandono de checkout

A analise detalhada dos insights está neste link:   
[Insights do projeto](./docs/readme/Insights.md)

# 🛠️  COMO EXECUTAR O PROJETO

Nesta seção explico o passo a passo pra configurar e executar o projeto localmente. 

## Pré-requisitos

Antes de começar, você precisará ter as seguintes ferramentas instaladas na sua máquina:
* [Python](https://www.python.org/downloads/) (versão 3.10 ou superior)
* [Poetry](https://python-poetry.org/docs/#installation) (para gerenciamento de dependências)
* [Git](https://git-scm.com) (opcional, mas recomendado)

## Instalação e Configuração

1. Clone o repositório:  
git clone [https://github.com/sergiorib/cla-omnibox.git](https://github.com/sergiorib/cla-omnibox.git)

2. Vá para o diretorio do projeto  
CD cla-omnibox

3. Instale as dependências e crie o ambiente virtual usando o Poetry:  
poetry install  

4. Execute o script de configuração inicial (este script criará as pastas locais necessárias para o projeto funcionar):
poetry run python ..\config\setup\cla_omnibox_setup.py

O programa de setup irá fazer o seguinte:   
  - Criar as pastas de dados  
  - Copiar arquivos de template de clientes e produtos  
      Estes arquivos contém alguns dados de clientes e produtos de anos anteriores aos que serão gerados (2024/2025).  
  - Gerar os dados
  Executa o programa "gerador_dados_omnibox.py" para gerar todos os dados no formato parquet conforme parametrização no arquivo "parametros_geracao_dados.xlsx" da pasta "config". 
  - Criar os dados rais para uso na ingestão
  Executa o programa "converte_parquet_raw.py" para transformar o parquet em dados realistas nos respectivos formatos de cada fonte (vendas, marketing e navegação) na pasta "raw".  

## Ingestão dos dados (raw -> bronze)  

###  5.1. Dados de vendas  
  Executar o programa de ingestão de vendas:  
  poetry run python .\src\ingestao\cla_omnibox_ingestao_vendas.py
   
 ### 5.2. Dados de navegação   
  Executar o programa de ingestão de dados de navegação:  
  poetry run python .\src\ingestao\cla_omnibox_ingestao_analytics.py  
   
###  5.3. Dados de marketing  
  A ingestão de dados de marketing será feita através de uma API que precisa estar rodando no momento em que o programa de ingestão for chamado.  

####  5.3.1. Execução da APi de Marketing
Abra uma nova janela no powershell (ou similar) e execute: 
poetry run uvicorn src.ingestao.cla_omnibox_ingestao_marketing_api:app --reload  
O resultado deve ser:  
FO:     127.0.0.1:32769 - "GET /openapi.json HTTP/1.1" 200 OK  
Confira no browser se está no ar, abra http://127.0.0.1:8000/docs  

**Mais alguns detalhes sobre a API para extração de dados de campanhas, gastos e ações.:**   
Omnibox Marketing API 1.0.0 OAS 3.1  
/openapi.json  
Métodos
GET /campaigns  
GET /actions    
GET /spend  

####  5.3.2. Executar o programa de ingestão de dados de marketing
Poetry run python .\src\ingestao\cla_omnibox_ingestao_marketing.py
   
## Exploração (EDA) 
Executar o notebook:  .\src\cla_omnibox_exploracao.ipynb

## Tratamento dos dados (bronze -> prata)
Executar o programa: 
Poetry run python .\src\cla_omnibox_tratamento.py

## Tratamento dos dados (prata -> ouro)
Executar o programa: 
Poetry run python .\src\cla_omnibox_tratamento.py


# 📞CONTATO:  
Autor: Sergio Ribeiro Cerqueira   
Contato: sergio.rib@live.com     
Linkedin:  [www.linkedin.com/in/sergio-ribeiro-cerqueira](https://www.linkedin.com/in/sergio-ribeiro-cerqueira)  
Portfólio:  [https://github.com/sergiorib/sergiorib](https://github.com/sergiorib/sergiorib)

