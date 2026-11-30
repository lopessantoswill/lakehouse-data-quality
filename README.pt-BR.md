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
- **Silver**: tipados e sem duplicatas, uma linha por classe de fundo por data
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
