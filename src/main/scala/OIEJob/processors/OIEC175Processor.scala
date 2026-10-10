package OIEJob.processors

import OIEJob.core.processor.OIEBaseProcessor
import OIEJob.models.OIEConfig

object OIEC175Processor extends OIEBaseProcessor {
  override def registro: String = "C175"

  val config: OIEConfig = super.config(
    """
      SELECT
        s.ID_PAI,
        s.ID,
        s.LINHA,
        s.ID_BASE,
        s.REG,
        s.IND_VEIC_OPER,
        s.CNPJ,
        s.UF,
        s.CHASSI_VEIC,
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