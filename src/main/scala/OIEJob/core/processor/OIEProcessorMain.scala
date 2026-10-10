package OIEJob.core.processor

import OIEJob.core.utils.ExternalTableCreator
import OIEJob.processors._
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.{DataFrame, SparkSession}

object OIEProcessorMain {
  // Lista de tabelas a serem processadas (centralizada para evitar repetição)
  private val TABLES_TO_PROCESS = List(
    "C100", "C170", "C175", "C179", "C190", "E200",
     "E210", "E220", "E230", "E240", "E250"
//    , "C197", "E111"
)

  // Mapeamento de processadores (centralizado)
  private val PROCESSORS = Map(
   "C100" -> OIEC100Processor.config,
    "C170" -> OIEC170Processor.config,
    "C175" -> OIEC175Processor.config,
    "C179" -> OIEC179Processor.config,
    "C190" -> OIEC190Processor.config,
    "E200" -> OIEE200Processor.config,
    "E210" -> OIEE210Processor.config,
    "E220" -> OIEE220Processor.config,
    "E230" -> OIEE230Processor.config,
    "E240" -> OIEE240Processor.config,
    "E250" -> OIEE250Processor.config,
//    "C197" -> OIEC197Processor.config,
//    "E111" -> OIEE111Processor.config
  )

  def setupSpark(appName: String): SparkSession = {
    SparkSession.builder()
      .appName(appName)
      .master("yarn")
      .config("spark.sql.parquet.writeLegacyFormat", "true")
      .config("spark.executor.instances", "20")
      .config("spark.sql.sources.partitionOverwriteMode", "dynamic") // Importante para overwrite parcial
      .getOrCreate()
  }

  def processInitialData(spark: SparkSession): (DataFrame, Map[String, DataFrame]) = {
    // 1. Processar tabelas principais
    val r0000 = spark.read.parquet("/datalake/bronze/sources/dbms/admoie/SPED_REG_0000")
    val sped_base = spark.read.parquet("/datalake/bronze/sources/dbms/admoie/SPED_BASE")

    // 2. Criar views temporárias
    r0000.createOrReplaceTempView("r0000")
    sped_base.createOrReplaceTempView("sped_base")

    // 3. Processar junção inicial
    val r0000xsped_base = spark.sql(
      """
      SELECT
        c.*,
        s.PERIODO,
        s.ULTIMA_OIE,
        CAST((s.DATAHORA_PROCESSAMENTO / 1000) AS TIMESTAMP) AS DATAHORA_PROCESSAMENTO,
        s.STATUS_PROCESSAMENTO,
        CONCAT(SUBSTRING(CAST(c.DT_INI AS STRING), 5, 4), SUBSTRING(CAST(c.DT_INI AS STRING), 3, 2)) AS PERIODO_0000
      FROM sped_base s
      INNER JOIN r0000 c ON s.id = c.id_base
      WHERE s.status_processamento IN ('10', '12', '13', '14')
      """
    )

    // 4. Escrever e cachear resultado
    r0000xsped_base
      .repartition(col("PERIODO")) // Força uma partição por valor de PERIODO
      .write
      .mode("overwrite")
      .option("compression", "lz4") // Compactação LZ4
      .partitionBy("PERIODO") // Estrutura de pastas particionadas
      .parquet("/datalake/prata/sources/dbms/admoie/REG_0000")
    val r0000Cached = spark.read.parquet("/datalake/prata/sources/dbms/admoie/REG_0000").cache()

    // 5. Carregar todas as tabelas necessárias
    val referenceData = TABLES_TO_PROCESS.map { table =>
      val df = spark.read.parquet(s"/datalake/bronze/sources/dbms/admoie/SPED_REG_$table")
      df.createOrReplaceTempView(s"r$table")
      (s"r$table", df)
    }.toMap

    (r0000Cached, referenceData)
  }

  def main(args: Array[String]): Unit = {
    val spark = setupSpark("OIE Processor")

    // Carregar todos os dados de referência
    val (r0000Cached, referenceData) = processInitialData(spark)

    // Processar todas as tabelas na ordem definida
    TABLES_TO_PROCESS.foreach { processorKey =>
      PROCESSORS.get(processorKey).foreach { config =>
        val processor = new OIEAbstractProcessor(spark) {}
        processor.process(referenceData + ("r0000" -> r0000Cached), config)
      }
    }
    ExternalTableCreator.main(Array())
    spark.stop()
  }
}
//SPEDProcessorMain.main(Array())