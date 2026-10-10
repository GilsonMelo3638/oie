//import org.apache.spark.SparkConf
//import org.apache.spark.sql.SparkSession
//
//// Configuração de autenticação LDAP para Hive (mesma do script original)
//val ldapUsername = "svc_bigdata"
//val ldapPassword = "@svc.bigdata1"
//
//// Cria uma configuração de Spark (mesma do script original)
//val conf = new SparkConf()
//conf.set("spark.hadoop.hive.server2.authentication", "LDAP")
//conf.set("spark.hadoop.hive.server2.authentication.ldap.url", "ldap://fazenda.net:389")
//conf.set("spark.hadoop.hive.server2.authentication.ldap.baseDN", "OU=USUARIOS,DC=fazenda,DC=net")
//conf.set("spark.hadoop.hive.server2.custom.authentication.username", ldapUsername)
//conf.set("spark.hadoop.hive.server2.custom.authentication.password", ldapPassword)
//
//// Cria o SparkSession com suporte ao Hive (mesma do script original)
//val spark = SparkSession.builder().config(conf).enableHiveSupport().getOrCreate()
//
//// Lista de tabelas (mesma do script original)
//val tables = List(
//"REG_C100", "REG_C170", "C175", "REG_C190", "E200", "E210", "E220", "E230", "E240", "E250"
//
//
//)
//
//// Comandos para excluir cada tabela externa
//tables.foreach { table =>
//  val dropTableSql = s"DROP TABLE IF EXISTS seec_prdc_declaracao_fiscal.sped_$table"
//  spark.sql(dropTableSql)
//  println(s"Tabela sped_$table excluída com sucesso.")
//}
//
//spark.close()