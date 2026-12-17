
/**
 * TRIGGER-READY WRAPPER
 * Point your timed trigger at this function.
 */
function trigger_generateReprocessedValueTable() {
  // Use getActiveSpreadsheet() for bound scripts
  const ss = SpreadsheetApp.getActiveSpreadsheet();

  // Call your main logic
  generateReprocessedValueTable(ss);
}

/**
 * Loads the SDE Ore and Group Processing Skill Map
 */
function getSdeSkillMap(ss) {
  if (!ss) ss = SpreadsheetApp.getActiveSpreadsheet();
  const skillMap = new Map();
  const sheet = ss.getSheetByName("SDE_SkillMap");
  if (!sheet) return skillMap;

  const lastRow = sheet.getLastRow();
  const lastCol = sheet.getLastColumn();
  if (lastRow < 2 || lastCol < 1) return skillMap;

  // Restrict fetch strictly to actual data bounds
  const data = sheet.getRange(1, 1, lastRow, lastCol).getValues();
  const headers = data[0].map(h => String(h).trim().toLowerCase());
  
  const groupIdx = headers.indexOf('groupid');
  const skillIdx = headers.indexOf('skillname');
  
  const gIdx = groupIdx !== -1 ? groupIdx : 0;
  const sIdx = skillIdx !== -1 ? skillIdx : 1;

  for (let i = 1; i < lastRow; i++) {
    const row = data[i];
    const groupId = Number(row[gIdx]);
    if (!groupId) continue; // Fast skip for empty rows

    const skillName = String(row[sIdx] || '').trim().toLowerCase();
    if (skillName) {
      skillMap.set(groupId, skillName);
    }
  }
  return skillMap;
}

/**
 * Loads character skills into a Map for fast row-by-row lookup
 */
function getCharacterSkillMap(ss) {
  if (!ss) ss = SpreadsheetApp.getActiveSpreadsheet();
  const skillMap = new Map();
  const charSheet = ss.getSheetByName("Character_Profile");
  if (!charSheet) return skillMap;

  const lastRow = charSheet.getLastRow();
  if (lastRow < 2) return skillMap;

  // Restrict fetch strictly to columns A through C (Skill Name, [unused], Multiplier)
  const data = charSheet.getRange(1, 1, lastRow, 3).getValues();

  for (let i = 1; i < lastRow; i++) {
    const row = data[i];
    const skillName = String(row[0] || '').trim().toLowerCase();
    if (!skillName) continue; // Fast skip empty skill entries

    const multiplier = parseFloat(row[2]);
    if (!isNaN(multiplier)) {
      skillMap.set(skillName, multiplier);
    }
  }
  return skillMap;
}

/**
 * REPROCESSING CONFIGURATION ENGINE (Driven by 'Reprocess Items' C3)
 * Splits Scrapmetal (locked 0.50 base) from Ore/Ice (Structure/Rig + Repro + ReproEff + Ore Skill + Implant).
 */
function getReprocessingConfig(ss) {
  if (!ss) ss = SpreadsheetApp.getActiveSpreadsheet();
  const config = {
    locationName: "Amarr VIII (NPC)",
    baseYield: 0.50,
    oreBaseYield: 0.50,
    tax: 0.00,
    reprocessingMultiplier: 1.00,
    reprocessingEffMultiplier: 1.00,
    scrapmetalMultiplier: 1.08,
    implantMultiplier: 1.00,
    skillMultipliers: {} // Lowercase skill name -> validated multiplier (Level 0 forced to 1.00)
  };

  try {
    // 1. Read Selected Location from 'Reprocess Items' cell C3
    const reproSheet = ss.getSheetByName("Reprocess Items");
    if (reproSheet) {
      const selectedLocation = reproSheet.getRange("C3").getValue();
      if (selectedLocation && String(selectedLocation).trim() !== "") {
        config.locationName = String(selectedLocation).trim();
      }
    }

    // 2. Fetch ALL Character Skills & Implants from 'Character_Profile'
    const charSheet = ss.getSheetByName("Character_Profile");
    if (charSheet) {
      const charData = charSheet.getDataRange().getValues();
      for (let i = 1; i < charData.length; i++) {
        const rawName = String(charData[i][0] || "").trim();
        if (!rawName) continue;

        const key = rawName.toLowerCase();
        const levelVal = charData[i][1];
        const rawMult = parseFloat(charData[i][2]);

        // Guard: If skill Level is explicitly 0, force multiplier to 1.00 even if Col C says 1.10
        const isZeroLevel = (levelVal === 0 || String(levelVal).trim() === "0");
        const validMult = isZeroLevel ? 1.00 : (!isNaN(rawMult) && rawMult > 0 ? rawMult : 1.00);

        config.skillMultipliers[key] = validMult;

        if (key === "reprocessing") {
          config.reprocessingMultiplier = validMult;
        } else if (key === "reprocessing efficiency") {
          config.reprocessingEffMultiplier = validMult;
        } else if (key === "scrapmetal processing") {
          config.scrapmetalMultiplier = validMult;
        } else if (key.includes("beancounter") || key.includes("rx-8") || key.includes("implant")) {
          config.implantMultiplier = validMult;
        }
      }
    }

    // 3. Match Location against 'Structure_Settings' Lookup Table
    const structSheet = ss.getSheetByName("Structure_Settings");
    if (structSheet) {
      const structData = structSheet.getDataRange().getValues();
      const headers = structData[0].map(h => String(h).trim().toLowerCase());

      const locIdx = headers.indexOf('location nickname');
      const yieldIdx = headers.indexOf('base yield');
      const taxIdx = headers.indexOf('tax');

      if (locIdx !== -1 && yieldIdx !== -1) {
        for (let i = 1; i < structData.length; i++) {
          const rowLoc = String(structData[i][locIdx]).trim();
          if (rowLoc.toLowerCase() === config.locationName.toLowerCase()) {
            const yieldVal = parseFloat(structData[i][yieldIdx]);
            if (!isNaN(yieldVal) && yieldVal > 0) {
              config.baseYield = yieldVal;
              config.oreBaseYield = yieldVal;
            }

            if (taxIdx !== -1 && structData[i][taxIdx] !== "" && structData[i][taxIdx] !== null) {
              const taxStr = String(structData[i][taxIdx]).replace('%', '').trim();
              const taxVal = parseFloat(taxStr) / 100;
              config.tax = !isNaN(taxVal) ? taxVal : 0.00;
            } else {
              config.tax = 0.00;
            }
            break;
          }
        }
      }
    }

    // 4. Compute Reference Efficiencies (Scrapmetal vs. Generic Ore)
    const taxFactor = 1 - config.tax;
    config.scrapEfficiency = 0.50 * config.scrapmetalMultiplier * taxFactor;
    config.oreBaseEfficiency = config.oreBaseYield * config.reprocessingMultiplier * config.reprocessingEffMultiplier * config.implantMultiplier * taxFactor;
    config.efficiency = config.scrapEfficiency;

  } catch (e) {
    console.warn("Reprocessing Config fallback used due to error: " + e.message);
    config.scrapEfficiency = 0.50 * 1.08;
    config.oreBaseEfficiency = 0.50;
    config.efficiency = config.scrapEfficiency;
  }

  return config;
}

/**
 * Returns (rawPrice + compressedPrice) / 2 when both exist in costMap,
 * or falls back to whichever non-zero price exists.
 */
function getBlendedOrePairPrice(tid, typeMap, typeByName, costMap) {
  const extract = (id) => {
    if (!id) return 0;
    const obj = costMap.get(id);
    if (!obj) return 0;
    if (typeof obj === 'object') return obj.landed ?? obj.raw ?? 0;
    return Number(obj) || 0;
  };

  const info = typeMap.get(tid);
  if (!info || !info.typeName) return extract(tid);

  const baseName = info.typeName.replace(/^Compressed\s+/i, '').trim().toLowerCase();
  const rawInfo = typeByName.get(baseName);
  const compInfo = typeByName.get(`compressed ${baseName}`);

  // Non-ore item (no compressed counterpart in SDE)
  if (!rawInfo || !compInfo) return extract(tid);

  const rawPrice = extract(rawInfo.typeID);
  const compPrice = extract(compInfo.typeID);

  if (rawPrice > 0 && compPrice > 0) return (rawPrice + compPrice) / 2;
  return rawPrice > 0 ? rawPrice : compPrice;
}

/**
 * REPROCESS CORE ENGINE (Raw Feed Execution - Mixed Batch + Compress-Merge + Pair-Avg Cost)
 */
function processReprocessingCore(ss, rawData, headerRow, options = {}) {
  const {
    onlyProcessValidBatches = true,
    compressAndMergeOres = true,
    onItemProcessed = null
  } = options;

  const LOG = (typeof LoggerEx !== 'undefined') ? LoggerEx.withTag('ReproCore') : console;

  if (!rawData || rawData.length <= headerRow + 1 || !rawData[headerRow]) {
    LOG.info("Reprocessing Core: No data rows found to process.");
    return { masterAggregation: new Map(), detailedResults: [] };
  }

  const headers = rawData[headerRow].map(h => String(h).trim().toLowerCase());

  const colIdx = {
    typeId: headers.indexOf("type id") > -1 ? headers.indexOf("type id") : headers.indexOf("type_id"),
    qty: headers.indexOf("quantity") > -1 ? headers.indexOf("quantity") : headers.indexOf("qty")
  };

  if (colIdx.typeId === -1 || colIdx.qty === -1) {
    LOG.error("Reprocessing Core: Could not find required 'Type ID' and 'Quantity' columns.");
    return { masterAggregation: new Map(), detailedResults: [] };
  }

  const materialMap = getSdeMaterialMap(ss);
  const typeEngine = getSdeTypeEngine(ss);
  const typeMap = typeEngine.byId;
  const typeByName = typeEngine.byName;

  // --- 1. PRE-COLLECT TYPE IDS (INCLUDING RAW + COMPRESSED PAIRS) & OUTPUT MINERALS ---
  const binTypeIds = new Set();
  const materialIdsToPrice = new Set();

  for (let i = headerRow + 1; i < rawData.length; i++) {
    const tid = parseInt(rawData[i][colIdx.typeId], 10);
    if (!tid || isNaN(tid)) continue;
    const matList = materialMap.get(tid);
    if (!matList) continue;

    binTypeIds.add(tid);

    // Pre-fetch both raw and compressed IDs so costMap has both for (raw + comp) / 2
    const tName = (typeMap.get(tid)?.typeName || '').trim();
    if (tName) {
      const baseName = tName.replace(/^Compressed\s+/i, '').trim().toLowerCase();
      const rawInfo = typeByName.get(baseName);
      const compInfo = typeByName.get(`compressed ${baseName}`);
      if (rawInfo) binTypeIds.add(rawInfo.typeID);
      if (compInfo) binTypeIds.add(compInfo.typeID);
    }

    for (let j = 0; j < matList.length; j++) {
      materialIdsToPrice.add(Number(matList[j].matID));
    }
  }

  if (binTypeIds.size === 0) {
    LOG.info("Reprocessing Core: No reprocessable items found in input rows.");
    return { masterAggregation: new Map(), detailedResults: [] };
  }

  const mineralPriceMap = _getBlendedCostMap(ss, Array.from(materialIdsToPrice), true);
  const costMap = _getBlendedCostMap(ss, Array.from(binTypeIds), false);

  // --- 2. LOAD CONFIG & SKILL MAPS ONCE ---
  const config = getReprocessingConfig(ss);
  const sdeSkillMap = getSdeSkillMap(ss);
  const taxFactor = 1 - (config.tax || 0);
  const scrapEfficiency = config.scrapEfficiency ?? (0.50 * (config.scrapmetalMultiplier || 1.08) * taxFactor);
  const oreBaseEfficiency = config.oreBaseEfficiency ?? (
    (config.oreBaseYield || config.baseYield || 0.50) *
    (config.reprocessingMultiplier || 1.00) *
    (config.reprocessingEffMultiplier || 1.00) *
    (config.implantMultiplier || 1.00) *
    taxFactor
  );
  const skillMultipliers = config.skillMultipliers || {};

  // --- 2.5 CONSOLIDATE RAW + COMPRESSED ORE STACKS & APPLY (RAW + COMPRESSED) / 2 PRICE ---
  const mergedStacks = new Map();

  for (let i = headerRow + 1; i < rawData.length; i++) {
    const row = rawData[i];
    const origTypeId = parseInt(row[colIdx.typeId], 10);
    const qty = parseInt(row[colIdx.qty], 10) || 0;

    if (!origTypeId || isNaN(origTypeId) || qty <= 0) continue;
    if (!materialMap.has(origTypeId)) continue;

    const origInfo = typeMap.get(origTypeId) || {};
    const origName = origInfo.typeName || `Unknown Item (${origTypeId})`;
    const targetSkillName = (sdeSkillMap.get(origTypeId) || 'scrapmetal processing').toLowerCase();
    const isOreOrIce = (targetSkillName !== 'scrapmetal processing');

    const unitCost = getBlendedOrePairPrice(origTypeId, typeMap, typeByName, costMap);

    let stackKey = `id:${origTypeId}`;
    let canonicalId = origTypeId;
    let canonicalName = origName;

    if (compressAndMergeOres && isOreOrIce) {
      const baseName = origName.replace(/^Compressed\s+/i, '').trim();
      const compInfo = typeByName.get(`compressed ${baseName.toLowerCase()}`);
      if (compInfo && materialMap.has(compInfo.typeID)) {
        stackKey = `ore:${baseName.toLowerCase()}`;
        canonicalId = compInfo.typeID;
        canonicalName = compInfo.typeName;
      }
    }

    if (!mergedStacks.has(stackKey)) {
      mergedStacks.set(stackKey, {
        typeId: canonicalId,
        typeName: canonicalName,
        totalQty: 0,
        unitCost: unitCost
      });
    }

    const entry = mergedStacks.get(stackKey);
    entry.totalQty += qty;
    if (unitCost > 0) entry.unitCost = unitCost;
  }

  // --- 3. PROCESS MERGED STACKS ---
  const masterAggregation = new Map();
  const detailedResults = [];
  let skippedIncomplete = 0;

  for (const stack of mergedStacks.values()) {
    const typeId = stack.typeId;
    const totalQty = stack.totalQty;
    const materials = materialMap.get(typeId);
    if (!materials) continue;

    const typeInfo = typeMap.get(typeId) || {};
    const portionSize = typeInfo.portionSize || 1;

    let batches = 0;
    if (portionSize === 1) {
      batches = totalQty;
    } else if (onlyProcessValidBatches) {
      batches = Math.floor(totalQty / portionSize);
    } else {
      batches = totalQty / portionSize;
    }

    if (batches <= 0) {
      skippedIncomplete++;
      continue;
    }

    const targetSkillName = (sdeSkillMap.get(typeId) || 'scrapmetal processing').toLowerCase();
    const isScrapmetal = (targetSkillName === 'scrapmetal processing');

    let rowEfficiency = 0;
    if (isScrapmetal) {
      rowEfficiency = scrapEfficiency;
    } else {
      const specificOreMult = skillMultipliers[targetSkillName] ?? 1.00;
      rowEfficiency = oreBaseEfficiency * specificOreMult;
    }

    const processedUnits = (portionSize === 1) ? totalQty : (batches * portionSize);
    const totalAcqCost = stack.unitCost > 0 ? (stack.unitCost * processedUnits) : 0;

    const derivedYields = deriveEffectiveMaterialCosts(
      materials,
      rowEfficiency,
      batches,
      mineralPriceMap,
      totalAcqCost
    );

    const itemResult = {
      typeId: typeId,
      typeName: stack.typeName,
      totalQty: totalQty,
      batches: batches,
      yields: derivedYields,
      totalMeltValue: derivedYields.reduce((sum, y) => sum + (y.yieldQty * (y.marketUnitPrice || 0)), 0),
      marketCost: stack.unitCost * totalQty
    };

    if (onItemProcessed) onItemProcessed(itemResult);
    detailedResults.push(itemResult);

    derivedYields.forEach(y => {
      if (!masterAggregation.has(y.materialID)) masterAggregation.set(y.materialID, { qty: 0, val: 0 });
      const agg = masterAggregation.get(y.materialID);
      agg.qty += y.yieldQty;
      agg.val += (y.yieldQty * (y.effectiveUnitPrice || 0));
    });
  }

  LOG.info(`Processed ${detailedResults.length} merged stacks. Skipped ${skippedIncomplete} stacks below portion size (${onlyProcessValidBatches ? 'strict batch mode' : 'preview mode'}).`);

  return { masterAggregation, detailedResults };
}



function trigger_reprocessItemsToLedger() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const log = typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('TRIGGER') : console;
  const SCRIPT_PROP = PropertiesService.getScriptProperties();
  const LEASE_KEY = 'reprocessItemsToLedger_LEASE';
  const NOW_MS = Date.now();
  
  const activeLease = parseInt(SCRIPT_PROP.getProperty(LEASE_KEY) || '0', 10);
  if (activeLease > NOW_MS) {
    log.warn("Skipping trigger_reprocessItemsToLedger: Active lease already exists.");
    return;
  }
  
  ss.toast("Attempting to secure lock...", "Reprocess Ledger", 3);
  
  const success = executeWithTryLock(() => {
    try {
      SCRIPT_PROP.setProperty(LEASE_KEY, (Date.now() + 240000).toString());
      
      ss.toast("Lock secured. Reprocessing items...", "Reprocess Ledger", 5);
      log.info("Manual trigger: reprocessItemsToLedger started.");
      
      reprocessItemsToLedger(ss);
      
      SCRIPT_PROP.setProperty('LAST_RUN_reprocessItemsToLedger', NOW_MS.toString());
      
      log.info("Manual trigger: reprocessItemsToLedger completed.");
      ss.toast("Reprocess ledger updated successfully.", "Reprocess Ledger", 5);
      return true;
    } catch (e) {
      log.error("Manual Reprocess Ledger failed: " + e.message);
      ss.toast("Reprocess pipeline encountered an error. Check logs.", "Reprocess Ledger", 8);
      return false;
    } finally {
      SCRIPT_PROP.deleteProperty(LEASE_KEY);
    }
  }, 'trigger_reprocessItemsToLedger', 240000);

  if (success === false) {
    ss.toast("System is currently busy or in Maintenance mode. Try again in a moment.", "Pipeline Blocked", 8);
  }
}

/**
 * REPROCESS TO LEDGER ENGINE (Aggregated) - Using Core D.R.Y.
 */
function reprocessItemsToLedger(ss) {
  ss = (ss && typeof ss.getSheetByName === 'function') ? ss : SpreadsheetApp.getActiveSpreadsheet();
  if (!ss) return console.error("Could not find active spreadsheet.");
  const LOG = (typeof LoggerEx !== 'undefined') ? LoggerEx.withTag('ReproLedger') : console;

  try {
    if (SpreadsheetApp.getUi().alert('Confirm', 'Process valid items to Ledger?', SpreadsheetApp.getUi().ButtonSet.YES_NO) !== SpreadsheetApp.getUi().Button.YES) return;
  } catch (e) { return; }

  const reproSheet = ss.getSheetByName("Reprocess Items");
  if (!reproSheet) return LOG.error("Missing sheet 'Reprocess Items'.");

  const lastRow = reproSheet.getLastRow();
  const rawData = reproSheet.getRange(1, 1, lastRow, 15).getValues();
  const headerRow = 3;

  const typeMap = getSdeTypeEngine(ss).byId;
  const coreResult = processReprocessingCore(ss, rawData, headerRow);
  const masterAggregation = coreResult.masterAggregation;

  if (masterAggregation.size > 0) {
    const ledgerPayload = [];
    const reproEventId = Utilities.getUuid();
    const timestamp = Utilities.formatDate(new Date(), ss.getSpreadsheetTimeZone(), "yyyy-MM-dd");

    masterAggregation.forEach((data, matID) => {
      ledgerPayload.push({
        date: timestamp,
        type_id: matID,
        item_name: typeMap.has(matID) ? typeMap.get(matID).typeName : `Unknown (${matID})`,
        qty: data.qty,
        unit_value: '',
        source: "REPROCESS",
        contract_id: reproEventId,
        char: "SYSTEM",
        unit_value_filled: data.qty > 0 ? Number(data.val / data.qty) : 0
      });
    });

    const result = ML.forSheet("Material_Ledger").upsert(['date', 'source', 'char', 'contract_id', 'type_id'], ledgerPayload);
    
    // LOGGING BUG FIXED HERE:
    LOG.info(`Aggregated reprocessing complete. Appended: ${result.appended || 0} | Updated: ${result.upserted || 0} rows.`);
  } else {
    LOG.info("No valid items to reprocess.");
  }
}

/**
 * Generates the Pending Reprocessing Yield summary table 
 * matching your target schema: type_id, item_name, quantity, price, total value
 */
function generatePendingReprocessingYield(ss) {
  if (!ss) ss = SpreadsheetApp.getActiveSpreadsheet();
  const LOG = (typeof LoggerEx !== 'undefined') ? LoggerEx.withTag('PendingYield') : console;

  const reproSheet = ss.getSheetByName("Reprocessing Bin");
  if (!reproSheet) {
    LOG.error("Missing sheet 'Reprocessing Bin'.");
    return;
  }

  const rawData = reproSheet.getDataRange().getValues();
  if (rawData.length <= 1) {
    LOG.info("Reprocessing Bin is empty.");
    return;
  }

  const headerRow = 0;
  const coreResult = processReprocessingCore(ss, rawData, headerRow, { onlyProcessValidBatches: false });
  const masterAggregation = coreResult.masterAggregation;

  const typeMap = getSdeTypeEngine(ss).byId;
  const outputRows = [];

  masterAggregation.forEach((data, matID) => {
    const typeInfo = typeMap.get(matID) || {};
    const itemName = typeInfo.typeName || `Unknown Item (${matID})`;
    const qty = data.qty;
    const unitPrice = qty > 0 ? (data.val / qty) : 0;
    const totalValue = qty * unitPrice;

    if (qty > 0) {
      outputRows.push([
        Number(matID),
        itemName,
        qty,
        Number(unitPrice.toFixed(2)),
        Number(totalValue.toFixed(2))
      ]);
    }
  });

  // Sort by total value descending so top high-value minerals appear first
  outputRows.sort((a, b) => b[4] - a[4]);

  const SHEET_NAME = "Pending Reprocessing Yield";
  let outSheet = ss.getSheetByName(SHEET_NAME) || ss.insertSheet(SHEET_NAME);
  outSheet.clearContents();

  const finalPayload = [
    ["type_id", "item_name", "quantity", "price", "total value"],
    ...outputRows
  ];

  if (finalPayload.length > 1) {
    outSheet.getRange(1, 1, finalPayload.length, 5).setValues(finalPayload);
    
    // --- NAMED RANGE & SHEET CLEANUP ---
    const lastRow = finalPayload.length;
    const maxRows = outSheet.getMaxRows();
    if (maxRows > lastRow) outSheet.deleteRows(lastRow + 1, maxRows - lastRow);

    const RANGE_NAME = "NR_PENDING_REPRO_YIELD";
    const finalRange = outSheet.getRange(1, 1, lastRow, 5);
    const existing = ss.getNamedRanges().find(r => r.getName() === RANGE_NAME);
    
    if (existing) {
      existing.setRange(finalRange);
    } else {
      ss.setNamedRange(RANGE_NAME, finalRange);
    }
    // -----------------------------------

    LOG.info(`Pending Reprocessing Yield updated with ${outputRows.length} materials. Range bound to ${RANGE_NAME}.`);
  } else {
    LOG.info("No materials generated from reprocessing bin.");
  }
}

/**
 * CALCULATE MELT VALUE (Asset Floor Logic - STACK LEVEL)
 * Logic: Calculates the total market ISK value of an item's reprocessed materials.
 * Handles EVE's "round down" yield mechanics at the stack level.
 */
function calculateMeltValue(materials, efficiency, batchCount, priceMap) {
  let totalValue = 0;
  const yieldDetails = [];

  if (!Array.isArray(materials) || batchCount <= 0 || efficiency <= 0) {
    return { totalValue: 0, yields: yieldDetails };
  }

  materials.forEach(mat => {
    // Round to 6 decimals before Math.floor to prevent IEEE-754 float drift on exact yields
    const yieldQty = Math.floor(Number((mat.qty * batchCount * efficiency).toFixed(6)));
    if (yieldQty <= 0) return;

    const rawEntry = priceMap ? priceMap.get(Number(mat.matID)) : 0;
    const extractedPrice = (typeof rawEntry === 'object' && rawEntry !== null)
      ? (rawEntry.landed ?? rawEntry.raw ?? 0)
      : Number(rawEntry);

    const unitPrice = (extractedPrice > 0 && !isNaN(extractedPrice)) ? extractedPrice : 0;
    const matValue = yieldQty * unitPrice;

    totalValue += matValue;
    yieldDetails.push({
      id: Number(mat.matID),
      qty: yieldQty,
      value: matValue,
      unitPrice: unitPrice
    });
  });

  return { totalValue: totalValue, yields: yieldDetails };
}

/**
 * DERIVE EFFECTIVE MATERIAL COSTS
 * Logic: Takes what you PAID for an item and distributes that cost 
 * across the resulting minerals based on their relative market value.
 * * @param {Array} materials - SDE material array [{matID, qty}, ...]
 * @param {number} efficiency - Your repro efficiency (e.g., 0.5 * 1.69)
 * @param {number} batchCount - 1 / portionSize
 * @param {Map} priceMap - Current Amarr Buy prices for minerals
 * @param {number} acquisitionCost - What you actually paid for the item (e.g., 1 ISK)
 */
function deriveEffectiveMaterialCosts(materials, efficiency, batchCount, priceMap, acquisitionCost) {
  // ADAPTER: Ensure priceMap returns a number, not an object
  // If priceMap stores {raw, landed}, grab .raw or .landed explicitly
  const numericPriceMap = new Map();
  priceMap.forEach((val, key) => {
    // If it's an object, grab the cost basis; if it's already a number, keep it
    numericPriceMap.set(key, (typeof val === 'object' && val.landed) ? val.landed : val);
  });

  const melt = calculateMeltValue(materials, efficiency, batchCount, numericPriceMap);

  if (!melt.totalValue || melt.totalValue <= 0) return [];

  const costRatio = (acquisitionCost <= 0) ? 0 : (acquisitionCost / melt.totalValue);

  return melt.yields.map(y => {
    // Ensure y.unitPrice is treated as a number
    const price = (typeof y.unitPrice === 'object' && y.unitPrice.landed) ? y.unitPrice.landed : y.unitPrice;

    return {
      materialID: y.id,
      yieldQty: y.qty,
      marketUnitPrice: price,
      effectiveUnitPrice: price * costRatio
    };
  });
}

// --- REPROCESSING CACHE VARIABLES ---
var _reproMaterialCache = null;
var _reproTypeCache = null;

function getSdeMaterialMap(ss) {
  if (_reproMaterialCache) return _reproMaterialCache;
  if (!ss) ss = SpreadsheetApp.getActiveSpreadsheet();
  
  const LOG = (typeof LoggerEx !== 'undefined') ? LoggerEx.withTag('ReproCache') : console;
  const materialMap = new Map();

  try {
    const sheet = ss.getSheetByName('SDE_invTypeMaterials');
    if (!sheet) {
      LOG.error("Sheet 'SDE_invTypeMaterials' not found.");
      return materialMap;
    }

    const lastRow = sheet.getLastRow();
    if (lastRow < 2) return materialMap;

    // Read locally in memory (bypasses REST API payload limits)
    const data = sheet.getRange(1, 1, lastRow, 3).getValues();
    const startRow = isNaN(Number(data[0][0])) ? 1 : 0;

    for (let i = startRow; i < data.length; i++) {
      const parentId = Number(data[i][0]);
      if (!parentId) continue;

      let materials = materialMap.get(parentId);
      if (!materials) {
        materials = [];
        materialMap.set(parentId, materials);
      }

      materials.push({
        matID: Number(data[i][1]),
        qty: Number(data[i][2])
      });
    }

    _reproMaterialCache = materialMap;
    return materialMap;

  } catch (e) {
    LOG.error("Failed to load SDE_invTypeMaterials locally: " + e.message);
    return materialMap;
  }
}

function getSdeTypeEngine(ss) {
  if (_reproTypeCache) return _reproTypeCache;
  if (!ss) ss = SpreadsheetApp.getActiveSpreadsheet();
  
  const byName = new Map();
  const byId = new Map();
  const LOG = (typeof LoggerEx !== 'undefined') ? LoggerEx.withTag('ReproCache') : console;

  try {
    const sheet = ss.getSheetByName('SDE_invTypes');
    if (!sheet) {
      LOG.error("Sheet 'SDE_invTypes' not found.");
      return { byName, byId };
    }

    const lastRow = sheet.getLastRow();
    if (lastRow < 2) return { byName, byId };

    const data = sheet.getDataRange().getValues();
    const headers = data[0].map(h => String(h).trim().toLowerCase());
    const idIdx = headers.indexOf('typeid');
    if (idIdx === -1) return { byName, byId };

    const nameIdx = headers.indexOf('typename');
    const portionIdx = headers.indexOf('portionsize');
    const groupIdx = headers.indexOf('groupid');

    for (let i = 1; i < data.length; i++) {
      const row = data[i];
      const id = Number(row[idIdx]);
      if (!id) continue;
      
      const groupID = groupIdx !== -1 ? Number(row[groupIdx]) || 0 : 0; 
      const rawPortion = portionIdx !== -1 ? Number(row[portionIdx]) : 1;
      const portionSize = isNaN(rawPortion) || rawPortion === 0 ? 1 : rawPortion;
      const typeName = nameIdx !== -1 ? String(row[nameIdx]).trim() : `Unknown Item (${id})`;

      const typeObj = { 
        typeID: id, 
        typeName: typeName, 
        portionSize: portionSize,
        groupID: groupID
      };

      byId.set(id, typeObj);
      if (typeName !== "") byName.set(typeName.toLowerCase(), typeObj);
    }

    _reproTypeCache = { byName, byId };
    return _reproTypeCache;

  } catch (e) {
    LOG.error("Failed to load SDE_invTypes locally: " + e.message);
    return { byName, byId };
  }
}

function generateReprocessedValueTable(ss) {
  const start = Date.now();
  if (!ss) ss = SpreadsheetApp.getActiveSpreadsheet();
  const LOG = (typeof LoggerEx !== 'undefined') ? LoggerEx.withTag('ReproValue') : console;

  LOG.info("Starting ultra-fast reprocessed value table generation...");

  const materialMap = getSdeMaterialMap(ss);
  let typeMap = new Map();
  let typeByName = new Map();
  try {
    const typeEngine = getSdeTypeEngine(ss);
    if (typeEngine && typeEngine.byId) typeMap = typeEngine.byId;
    if (typeEngine && typeEngine.byName) typeByName = typeEngine.byName;
  } catch (e) {
    LOG.warn("getSdeTypeEngine missing or failed. Defaulting to empty names.");
  }

  const allProcessableIds = Array.from(materialMap.keys());

  // 1. BULK COLLECT REQUIRED MATERIAL IDS
  const requiredMatIds = new Set();
  for (let i = 0, len = allProcessableIds.length; i < len; i++) {
    const recipe = materialMap.get(allProcessableIds[i]);
    if (recipe) {
      for (let j = 0, rLen = recipe.length; j < rLen; j++) {
        requiredMatIds.add(Number(recipe[j].matID));
      }
    }
  }

  // 2. BULK FETCH PRICING MAPS ONCE
  let mineralPriceMap = new Map();
  let costMap = new Map();
  try {
    mineralPriceMap = _getBlendedCostMap(ss, Array.from(requiredMatIds), true);
    costMap = _getBlendedCostMap(ss, allProcessableIds, false);
  } catch (e) {
    LOG.warn("_getBlendedCostMap missing or failed. Defaulting prices to 0.");
  }

  // 3. LOAD CONFIG & SKILL MAPS ONCE (Matches processReprocessingCore 1:1)
  const config = getReprocessingConfig(ss);
  const sdeSkillMap = getSdeSkillMap(ss);
  const taxFactor = 1 - (config.tax || 0);
  const scrapEfficiency = config.scrapEfficiency ?? (0.50 * (config.scrapmetalMultiplier || 1.08) * taxFactor);
  const oreBaseEfficiency = config.oreBaseEfficiency ?? (
    (config.oreBaseYield || config.baseYield || 0.50) *
    (config.reprocessingMultiplier || 1.00) *
    (config.reprocessingEffMultiplier || 1.00) *
    (config.implantMultiplier || 1.00) *
    taxFactor
  );
  const skillMultipliers = config.skillMultipliers || {};

  // 4. VECTORIZED IN-MEMORY MAPPING (O(N) single-pass)
  const outputRows = [];
  const now = new Date();

  for (let i = 0, len = allProcessableIds.length; i < len; i++) {
    const tid = allProcessableIds[i];
    const materials = materialMap.get(tid);
    if (!materials) continue;

    const typeInfo = typeMap.get(tid) || {};
    const portionSize = typeInfo.portionSize || typeInfo.portion || 1;

    const targetSkillName = (sdeSkillMap.get(tid) || 'scrapmetal processing').toLowerCase();
    const isScrapmetal = (targetSkillName === 'scrapmetal processing');

    let rowEfficiency = 0;
    if (isScrapmetal) {
      rowEfficiency = scrapEfficiency;
    } else {
      const specificOreMult = skillMultipliers[targetSkillName] ?? 1.00;
      rowEfficiency = oreBaseEfficiency * specificOreMult;
    }

    let meltValue = 0.0;

    for (let j = 0, mLen = materials.length; j < mLen; j++) {
      const mat = materials[j];
      const qtyPerUnit = (mat.qty * rowEfficiency) / portionSize;
      const priceObj = mineralPriceMap.get(Number(mat.matID));
      const price = (typeof priceObj === 'object' && priceObj !== null)
        ? (priceObj.landed ?? priceObj.raw ?? 0.0)
        : (Number(priceObj) || 0.0);

      meltValue += (qtyPerUnit * price);
    }

    const marketCost = getBlendedOrePairPrice(tid, typeMap, typeByName, costMap);

    const profit = meltValue - marketCost;
    const margin = marketCost > 0 ? (profit / marketCost) : 0.0;

    outputRows.push([
      parseInt(tid, 10),
      typeInfo.typeName || `Unknown Item (${tid})`,
      Number(marketCost.toFixed(2)),
      Number(meltValue.toFixed(2)),
      Number(profit.toFixed(2)),
      Number(margin.toFixed(4)),
      now
    ]);
  }

  if (outputRows.length === 0) {
    LOG.error("No items processed. Check if SDE_invTypeMaterials has data.");
    return;
  }

  // 5. SORT IN MEMORY BY MARGIN % DESCENDING
  outputRows.sort((a, b) => b[5] - a[5]);

  const finalPayload = [
    ["Type ID", "Item Name", "Market Cost", "Melt Value", "Profit", "Margin %", "Updated"],
    ...outputRows
  ];

  // 6. SURGICAL SHEET WRITE
  const SHEET_NAME = "Reprocessed_Material_Values";
  const RANGE_NAME = "NR_REPRO_VALUE_TABLE";
  let outSheet = ss.getSheetByName(SHEET_NAME) || ss.insertSheet(SHEET_NAME);

  const payloadRows = finalPayload.length;
  const payloadCols = finalPayload[0].length;
  const currentRows = outSheet.getMaxRows();

  if (currentRows < payloadRows) {
    outSheet.insertRowsAfter(currentRows, payloadRows - currentRows);
  } else if (currentRows > payloadRows + 50) {
    outSheet.deleteRows(payloadRows + 1, currentRows - payloadRows);
  }

  const targetRange = outSheet.getRange(1, 1, payloadRows, payloadCols);
  targetRange.setValues(finalPayload);

  // 7. SAFE NAMED RANGE ASSIGNMENT
  const existingRange = ss.getNamedRanges().find(r => r.getName() === RANGE_NAME);
  if (existingRange) {
    existingRange.setRange(targetRange);
  } else {
    ss.setNamedRange(RANGE_NAME, targetRange);
  }

  const totalTimeSec = ((Date.now() - start) / 1000).toFixed(1);
  LOG.info(`Done: ${outputRows.length} items processed and written in ${totalTimeSec}s.`);
}

function repairSdeSkillMap() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const skillSheet = ss.getSheetByName('SDE_SkillMap');
  if (!skillSheet) {
    throw new Error('Missing SDE_SkillMap sheet.');
  }

  const typeMap = getSdeTypeEngine(ss).byId;

  // True EVE Reprocessing Skill by SDE groupID (post-2021 Ore Reprocessing rework)
  const GROUP_TO_SKILL = {
    // Simple Ore Processing (Veldspar, Scordite, Pyroxeres, Plagioclase)
    462: 'Simple Ore Processing', 460: 'Simple Ore Processing',
    459: 'Simple Ore Processing', 458: 'Simple Ore Processing',
    // Coherent Ore Processing (Omber, Kernite, Jaspet, Hemorphite, Hedbergite)
    469: 'Coherent Ore Processing', 457: 'Coherent Ore Processing',
    456: 'Coherent Ore Processing', 455: 'Coherent Ore Processing',
    454: 'Coherent Ore Processing',
    // Variegated Ore Processing (Gneiss, Dark Ochre, Crokite)
    467: 'Variegated Ore Processing', 453: 'Variegated Ore Processing',
    452: 'Variegated Ore Processing',
    // Complex Ore Processing (Bistot, Arkonor, Spodumain)
    451: 'Complex Ore Processing', 450: 'Complex Ore Processing',
    461: 'Complex Ore Processing',
    // Mercoxit & Abyssal
    468: 'Mercoxit Ore Processing',
    1996: 'Abyssal Ore Processing',
    // Moon Ores (Ubiquitous, Common, Uncommon, Rare, Exceptional)
// Moon Ores (Exact in-game Resource Processing skills by rarity tier)
    1884: 'Ubiquitous Moon Ore Processing',
    1920: 'Common Moon Ore Processing',
    1921: 'Uncommon Moon Ore Processing',
    1922: 'Rare Moon Ore Processing',
    1923: 'Exceptional Moon Ore Processing',
    // Ice
    465: 'Ice Processing'
  };

  // Read existing SDE_SkillMap (strip out non-reprocessable Gas Cloud Harvesting rows)
  const existingData = skillSheet.getDataRange().getValues();
  const skillMap = new Map();
  for (let i = 1; i < existingData.length; i++) {
    const tid = Number(existingData[i][0]);
    const req = String(existingData[i][1] || '').trim();
    if (tid > 0 && req && req.toLowerCase() !== 'gas cloud harvesting') {
      skillMap.set(tid, req);
    }
  }

  // Override all Asteroid / Moon / Ice types from SDE_invTypes
  let updatedCount = 0;
  for (const [rawId, info] of typeMap.entries()) {
    const tid = Number(rawId);
    const gid = Number(info.groupID) || 0;
    const tName = String(info.typeName || '').toLowerCase();

    if (tid <= 0) continue;

    if (GROUP_TO_SKILL[gid]) {
      skillMap.set(tid, GROUP_TO_SKILL[gid]);
      updatedCount++;
    } else if (tName.includes('aberrant ')) {
      // Catch newer Triglavian/aberrant ores (Polycrase, Kangite, Moissanite, etc.)
      skillMap.set(tid, 'Simple Ore Processing');
      updatedCount++;
    }
  }

  const outRows = [['typeID', 'requiredSkill']];
  Array.from(skillMap.entries())
    .sort((a, b) => a[0] - b[0])
    .forEach(([tid, skill]) => outRows.push([tid, skill]));

  skillSheet.clearContents();
  skillSheet.getRange(1, 1, outRows.length, 2).setValues(outRows);
  console.log(`Repaired SDE_SkillMap: ${updatedCount} ore/ice entries updated (${outRows.length - 1} total rows).`);
}
