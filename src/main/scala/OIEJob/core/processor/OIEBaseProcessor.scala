package OIEJob.core.processor

import OIEJob.models.OIEConfig

trait OIEBaseProcessor {
  // Método abstrato que cada processador deve implementar
  def registro: String

  // Métodos para gerar caminhos automaticamente
  protected def inputPath: String =
    s"/datalake/bronze/sources/dbms/admoie/SPED_REG_$registro"

  protected def outputPath: String =
    s"/datalake/prata/sources/dbms/admoie/REG_$registro"

  // Método para criar a configuração
  def config(query: String): OIEConfig =
    OIEConfig(inputPath, outputPath, query)
}