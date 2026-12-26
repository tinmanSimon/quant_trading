"""Explicit additional partitions to keep new issuances and conversions out of stale ticker histories."""
# Dates are exchange sessions for the later instrument. Where there is a multi-day gap,
# the last observation of the old security is also recorded by the audit.
REUSE = {
 'ALTM':'2024-01-04','BEAG':'2024-12-16','BMMX':'2026-10-15','BTTC':'2025-10-02','CALI':'2024-10-10',
 'CAMP':'2024-10-11','CRWG':'2025-08-11','CRY':'2026-04-28','CURR':'2024-09-03','DOO':'2025-12-08',
 'ETEC':'2023-03-31','FDIV':'2023-09-20','FFR':'2026-09-30','GLDB':'2025-10-24','LIFE':'2026-01-29',
 'META':'2022-06-09','PHOS':'2026-08-10','PMGM':'2023-08-22','SATS':'2026-10-20','SIMA':'2024-08-30',
 'SOLS':'2025-10-30','SPCX':'2026-06-12','STRC':'2025-07-30','SWAG':'2022-12-16','VHUB':'2026-01-30',
 'WSML':'2025-04-03','WSTN':'2025-12-31','WW':'2025-07-07'
}
# Corporate actions in which the old line and the new line are economically different.
# A predecessor of the acquirer may instead map to the later trading line.
SPECIAL = {
 'MCHB':('2025-09-02','HMST becomes MCHB. The old OTC shares are different.','ECA2025-484'),
 'INBX':('2024-05-31','New issue after acquisition and spinoff.','dtn2024-16'),
 'RNA':('2026-02-27','New spinoff shares after RNA became RNAM.','ECA2026-89'),
 'CWBC':('2024-04-01','Acquirer CVCY uses CWBC. Exchange for former CWBC shares is not one to one.','ECA2024-160'),
 'STRR':('2025-09-05','Hudson Global adopts the retired common symbol.','ECA2025-434'),
 'SUPN':('2026-11-03','Acquirer INDV takes SUPN. Old SUPN holders have a non-unit exchange.','ECA2026-742'),
 'TTGT':('2024-12-03','Shares of the combined business and separate cash consideration.','ECA2024-591'),
 'CHGX':('2025-04-07','Surviving ETF uses CHGX. The former CHGX conversion was not one to one.','dtn2025-11'),
 'COEP':('2022-10-31','Combined Bull Horn company replaces old OTC shares.','ECA2022-314'),
 'NUKK':('2023-12-26','Brilliant acquisition combination replaces old OTC shares.','ECA2023-761'),
 'PDLB':('2022-01-28','Conversion to Ponce at 1.3952 shares per share.','ECA2022-15'),
}
# This is a return to the same ticker via an intervening listing, not a reconstruction from price moves.
RETURNS={'FISV':'2025-11-11'}
CUTS={**REUSE,**{s:t[0] for s,t in SPECIAL.items()},**RETURNS}
# Daily listing evidence: additional cuts at exact boundaries, including temporary
# ticker changes that would otherwise hide the intervening price history.
SPECIAL.update({
 'AZPN':('2022-05-17','Consideration included cash plus 0.42 new shares. No simple ticker continuation.','ECA2022-100'),
 'TOROV':('2025-04-11','Distinct 2023 when-issued and 2025 ex-distribution contracts.','ECA2025-156'),
})
REUSE.update({'EOSEW':'2026-08-04','CRACU':'2025-11-07','MRP_WI':'2025-11-24'})
RETURNS.update({'CIGL':'2026-07-21','FLD':'2025-02-19','MSPR':'2024-12-09'})
CUTS={**REUSE,**{s:t[0] for s,t in SPECIAL.items()},**RETURNS}
