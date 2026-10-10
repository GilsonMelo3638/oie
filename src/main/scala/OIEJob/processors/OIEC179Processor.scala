package OIEJob.processors

import OIEJob.core.processor.OIEBaseProcessor
import OIEJob.models.OIEConfig

object OIEC179Processor extends OIEBaseProcessor {
  override def registro: String = "C179"

  val config: OIEConfig = super.config(
    """
      SELECT
        s.ID_PAI,
        s.ID,
        s.LINHA,
        s.ID_BASE,
        s.REG,
        CAST(s.BC_ST_ORIG_DEST AS DECIMAL(18, 2)) AS BC_ST_ORIG_DEST,
        CAST(s.ICMS_ST_REP as DECIMAL(18,2)) AS ICMS_ST_REP,
        CAST(s.ICMS_ST_COMPL AS DECIMAL(18, 2)) AS ICMS_ST_COMPL,
        CAST(s.BC_RET as DECIMAL(18,2)) AS BC_RET,
        CAST(s.ICMS_RET AS DECIMAL(18, 2)) AS ICMS_RET,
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