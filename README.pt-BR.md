# lakehouse-data-quality

> Pipeline lakehouse com framework de qualidade de dados, sobre dados públicos de fundos de investimento da CVM.

English version: [README.md](README.md)

## Por que este projeto
Dados de fundos alimentam processos diários críticos: valor da cota, patrimônio
líquido, captações e resgates. Dado errado aqui vira decisão errada. Este projeto
constrói um pipeline que ingere, trata e **valida** esses dados automaticamente.

## Dados
Informe Diário de fundos de investimento, da CVM (Comissão de Valores Mobiliários):
https://dados.cvm.gov.br/dataset/fi-doc-inf_diario
Licença Open Database License (ODbL). Os arquivos de dados não ficam neste repositório.

## Arquitetura planejada
- **Bronze**: informes diários brutos, como a fonte publica
- **Silver**: tipados e sem duplicatas, uma linha por classe de fundo por data, mais de uma linha para fundo de subclasse
- **Gold**: métricas prontas para análise
- **Qualidade de dados**: regras de validação escritas em YAML, com tabela de histórico dos resultados

## Stack
PySpark · Spark SQL · Databricks · Delta Lake · Git

## Roadmap
- [x] Repositório e README
- [ ] Ingestão dos informes diários da CVM na bronze
- [ ] Camada silver: tipos, deduplicação, chaves
- [ ] Regras de qualidade em YAML
- [ ] Histórico dos resultados de qualidade e alertas
- [ ] Otimização de performance com métricas de antes/depois

## Sobre mim
Atuo na área de passivo no mercado de fundos de investimentos, a publicação de cotas é um ponto importante no ponto de vista regulatório como para o consumo do cotista, mercado, parceiros.

Meu inicio no mercado financeiro foi como suporte em TI, passei por suporte de sistemas de Backoffice para corretoras e hoje atuo como Especialista de processamento de fundos mas especificamente com passivo, atuando com come cotas, cumprindo a regulação dos fundos FIP.

Um dos desafios deste último ano foi desenvolver soluções para validar a cota processada e facilitar a rotina de envio das cotas ao mercado, utilizei soluções com Python, Flask, Sqlite.

Neste repositorio vou trazer o Informe Diário da CVM e tratar em camadas bronze, silver e gold, ou seja medallion