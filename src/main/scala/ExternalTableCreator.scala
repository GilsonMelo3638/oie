
import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession

object ExternalTableCreator {

  // Configuração de autenticação LDAP para Hive
  private val ldapUsername = "svc_bigdata"
  private val ldapPassword = "@svc.bigdata1"

  // Cria uma configuração de Spark
  private val conf = new SparkConf()
    .set("spark.hadoop.hive.server2.authentication", "LDAP")
    .set("spark.hadoop.hive.server2.authentication.ldap.url", "ldap://fazenda.net:389")
    .set("spark.hadoop.hive.server2.authentication.ldap.baseDN", "OU=USUARIOS,DC=fazenda,DC=net")
    .set("spark.hadoop.hive.server2.custom.authentication.username", ldapUsername)
    .set("spark.hadoop.hive.server2.custom.authentication.password", ldapPassword)

  // Cria o SparkSession com suporte ao Hive
  private val spark = SparkSession.builder()
    .config(conf)
    .enableHiveSupport()
    .getOrCreate()

  def createExternalTables(
                            documento: String,
                            parquetPath: String,
                            tables: List[String]
                          ): Unit = {

    tables.foreach { table =>

      val tableName =
        s"seec_prdc_declaracao_fiscal.${documento}_${table}"

      val location = s"$parquetPath/$table"

      println(s"Iniciando processamento da tabela: $tableName")
      println(s"Caminho dos dados: $location")

      try {

        // 1. Ler os dados Parquet para obter o esquema
        val df = spark.read.parquet(location)

        // 2. Excluir a coluna de partição do esquema principal
        val schemaWithoutPartition =
          df.schema.filter(_.name != "PERIODO_SPED_BASE")

        // 3. Construir a definição SQL das colunas
        val schemaSql = schemaWithoutPartition
          .map { field =>
            s"`${field.name}` ${field.dataType.sql}"
          }
          .mkString(",\n")

        // 4. Excluir a tabela externa existente
        // Os ficheiros Parquet no HDFS são mantidos
        spark.sql(s"DROP TABLE IF EXISTS $tableName")

        println(s"Tabela anterior excluída: $tableName")

        // 5. Criar novamente a tabela externa particionada
        val createTableSql =
          s"""
             |CREATE EXTERNAL TABLE $tableName (
             |  $schemaSql
             |)
             |PARTITIONED BY (PERIODO_SPED_BASE STRING)
             |STORED AS PARQUET
             |LOCATION '$location'
             |""".stripMargin

        spark.sql(createTableSql)

        println(s"Tabela externa criada: $tableName")

        // 6. Recuperar as partições existentes no HDFS
        spark.sql(s"MSCK REPAIR TABLE $tableName")

        println(s"Partições recuperadas: $tableName")

        // 7. Atualizar os metadados da tabela
        spark.sql(s"REFRESH TABLE $tableName")

        println(s"Tabela atualizada com sucesso: $tableName")

      } catch {
        case e: Exception =>
          System.err.println(
            s"Erro ao processar a tabela $tableName: ${e.getMessage}"
          )
          throw e
      }
    }
  }

  def dropExternalTables(
                          documento: String,
                          tables: List[String]
                        ): Unit = {

    tables.foreach { table =>

      val tableName =
        s"seec_prdc_declaracao_fiscal.${documento}_${table}"

      spark.sql(s"DROP TABLE IF EXISTS $tableName")

      println(s"Tabela $tableName excluída com sucesso.")
    }
  }

  def main(args: Array[String]): Unit = {

    val datasets = List(
      (
        "oie",
        "hdfs:///datalake/prata/sources/dbms/admoie",
        List(
          "REG_0000",
          "REG_C100",
          "REG_C170",
          "REG_C175",
          "REG_C179",
          "REG_C190",
          "REG_E200",
          "REG_E220",
          "REG_E230",
          "REG_E240",
          "REG_E250"
          // Para incluir o REG_E111, retirar o comentário:
          // ,"REG_E111"
        )
      )
    )

    // Criar as tabelas externas
    datasets.foreach {
      case (documento, parquetPath, tables) =>
        createExternalTables(documento, parquetPath, tables)
    }

    // Para excluir as tabelas sem as recriar, descomentar:
    // datasets.foreach {
    //   case (documento, _, tables) =>
    //     dropExternalTables(documento, tables)
    // }
  }
}

// Executar no console Scala:
// ExternalTableCreator.main(Array())
