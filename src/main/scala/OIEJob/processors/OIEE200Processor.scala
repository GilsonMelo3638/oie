package OIEJob.processors

import OIEJob.core.processor.OIEBaseProcessor
import OIEJob.models.OIEConfig

object OIEE200Processor extends OIEBaseProcessor {
  override def registro: String = "E200"
  val config: OIEConfig = super.config(
    """
      SELECT
        s.ID_PAI,
        s.ID,
        s.LINHA,
        s.ID_BASE,
        s.REG,
        s.UF,
        to_date(CAST(s.DT_INI AS STRING), 'ddMMyyyy') as DT_INI,
        to_date(CAST(s.DT_FIN AS STRING), 'ddMMyyyy') as DT_FIN,
        c.ULTIMA_OIE,
        c.PERIODO_0000,
        c.CPF AS CPF_0000,
        c.CNPJ AS CNPJ_0000,
        c.IE AS IE_0000,
        c.PERIODO AS PERIODO_SPED_BASE
      FROM input_reg s
      INNER JOIN r0000 c ON s.id_base = c.id_base
    """
  )
}