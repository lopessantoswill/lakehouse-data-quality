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
- **Silver**: tipados e sem duplicatas, uma linha por classe de fundo por data (uma por subclasse, quando a classe tem subclasses)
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
Trabalho no passivo de fundos de investimento, a área que cuida de cotas e cotistas. A publicação da cota é um ponto crítico: é exigência regulatória e é consumida por cotistas, mercado e parceiros.

Comecei no mercado financeiro no suporte de TI, passei pelo suporte a sistemas de backoffice de corretoras e hoje sou especialista em processamento de fundos, mais especificamente no passivo: come-cotas e cumprimento da regulação de FIPs.

No último ano, desenvolvi soluções em Python, Flask e SQLite para validar a cota processada e facilitar o envio das cotas ao mercado.

Neste repositório, trago o Informe Diário da CVM e organizo os dados em camadas bronze, silver e gold (arquitetura medallion), com foco em qualidade de dados.