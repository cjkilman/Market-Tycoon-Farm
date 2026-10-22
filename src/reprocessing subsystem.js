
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
 */
function getReprocessingConfig(ss) {
  if (!ss) ss = SpreadsheetApp.getActiveSpreadsheet();
  const config = {
    locationName: "Amarr VIII (NPC)",
    baseYield: 0.50,
    tax: 0.00,
    scrapmetalMultiplier: 1.08 // Default fallback (Scrapmetal IV)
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

    // 2. Fetch Character Skills from 'Character_Profile'
    const charSheet = ss.getSheetByName("Character_Profile");
    if (charSheet) {
      const charData = charSheet.getDataRange().getValues();
      for (let i = 1; i < charData.length; i++) {
        if (String(charData[i][0]).trim() === "Scrapmetal Processing") {
          const charMultiplier = parseFloat(charData[i][2]);
          if (!isNaN(charMultiplier)) config.scrapmetalMultiplier = charMultiplier;
          break;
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
            if (!isNaN(yieldVal)) config.baseYield = yieldVal;

            if (taxIdx !== -1 && structData[i][taxIdx] !== "") {
              const taxStr = String(structData[i][taxIdx]).replace('%', '').trim();
              const taxVal = parseFloat(taxStr) / 100;
              if (!isNaN(taxVal)) config.tax = taxVal;
            } else {
              config.tax = 0.00; // Default to 0% if blank/NaN (like NPC stations)
            }
            break;
          }
        }
      }
    }

    // 4. Calculate Final Efficiency
    config.efficiency = config.baseYield * config.scrapmetalMultiplier * (1 - config.tax);

  } catch (e) {
    console.warn("Reprocessing Config fallback used due to error: " + e.message);
    config.efficiency = 0.50 * 1.08 * 1.0; 
  }

  return config;
}


/**
 * REPROCESS CORE ENGINE (Raw Feed Execution - Mixed Batch Ready)
 */
function processReprocessingCore(ss, rawData, headerRow, options = {}) {
  const { 
    onlyProcessValidBatches = true, 
    onItemProcessed = null 
  } = options;

  const LOG = (typeof LoggerEx !== 'undefined') ? LoggerEx.withTag('ReproCore') : console;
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
  const typeMap = getSdeTypeEngine(ss).byId; 

  const materialIdsToPrice = new Set();
  materialMap.forEach(matList => {
    matList.forEach(m => materialIdsToPrice.add(Number(m.matID)));
  });

  const mineralPriceMap = _getBlendedCostMap(ss, Array.from(materialIdsToPrice), true);
  const costMap = _getBlendedCostMap(ss, Array.from(materialMap.keys()), false);

  // --- 1. LOAD CONFIG & SKILL MAPS ONCE ---
  const config = getReprocessingConfig(ss); // Gets baseYield and tax from C3
  const sdeSkillMap = getSdeSkillMap(ss);   // Gets the SDE Group-to-Skill mapping
  const charSkillMap = getCharacterSkillMap(ss); // Gets your Character's multipliers

  const masterAggregation = new Map();
  const detailedResults = [];
  let skippedIncomplete = 0;

  for (let i = headerRow + 1; i < rawData.length; i++) {
    const row = rawData[i];
    const typeId = parseInt(row[colIdx.typeId], 10);
    const totalQty = parseInt(row[colIdx.qty], 10) || 0;

    if (!typeId || isNaN(typeId)) continue;

    const typeInfo = typeMap.get(typeId) || {};
    const portionSize = typeInfo.portionSize || 1;
    const groupID = typeInfo.groupID || 0; // Requires groupID from type engine

    // Evaluate each row's quantity directly against its portion size
    let batches = 0;
    if (portionSize === 1) {
      batches = totalQty; // Unstackable modules/crystals processed per unit
    } else {
      batches = Math.floor(totalQty / portionSize);
    }

    if (batches <= 0) {
      skippedIncomplete++;
      continue;
    }

    const materials = materialMap.get(typeId);
    if (!materials) continue;

    // --- 2. ROW-BY-ROW SKILL EFFICIENCY MATH ---
    // Look up the required skill from SDE_SkillMap, fallback to scrapmetal
    const targetSkillName = sdeSkillMap.get(groupID) || 'scrapmetal processing';
    
    // Grab character multiplier, fallback to 1.08 if missing
    const skillMultiplier = charSkillMap.get(targetSkillName) || charSkillMap.get('scrapmetal processing') || 1.08;
    
    // Calculate unique efficiency for this specific item row
    const rowEfficiency = config.baseYield * skillMultiplier * (1 - config.tax);

    const costObj = costMap.get(typeId);
    const inputUnitCost = (costObj && typeof costObj.landed === 'number') ? costObj.landed : 0;
    const totalAcqCost = inputUnitCost > 0 ? inputUnitCost * (batches * portionSize) : -1;

    // --- 3. APPLY ROW EFFICIENCY ---
    const derivedYields = deriveEffectiveMaterialCosts(materials, rowEfficiency, batches, mineralPriceMap, totalAcqCost / batches);

    const itemResult = {
      typeId: typeId,
      typeName: typeInfo.typeName || `Unknown Item (${typeId})`,
      totalQty: totalQty,
      batches: batches,
      yields: derivedYields,
      totalMeltValue: derivedYields.reduce((sum, y) => sum + (y.yieldQty * (y.marketUnitPrice || 0)), 0),
      marketCost: inputUnitCost * totalQty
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

  LOG.info(`Processed raw rows. Skipped ${skippedIncomplete} items due to quantity being below portion size.`);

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

  materials.forEach(mat => {
    // THE FIX: EVE calculates the yield for the ENTIRE STACK before flooring.
    // Our previous logic floored it per batch, causing us to lose decimal dust 
    // on every single batch multiplier across large stacks.
    const yieldQty = Math.floor(mat.qty * batchCount * efficiency);

    let unitPrice = priceMap.get(Number(mat.matID));
    if (!unitPrice || unitPrice <= 0) {
      unitPrice = 1;
    }

    const matValue = yieldQty * unitPrice;

    totalValue += matValue;
    if (yieldQty > 0) {
      yieldDetails.push({ id: mat.matID, qty: yieldQty, value: matValue, unitPrice: unitPrice });
    }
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

  const costRatio = (acquisitionCost <= 0) ? 1.0 : (acquisitionCost / melt.totalValue);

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
  try {
    const typeEngine = getSdeTypeEngine(ss);
    if (typeEngine && typeEngine.byId) typeMap = typeEngine.byId;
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

  const config = getReprocessingConfig(ss);
  const efficiency = config.efficiency;

  // 3. VECTORIZED IN-MEMORY MAPPING (O(N) single-pass)
  const outputRows = [];
  const now = new Date();

  for (let i = 0, len = allProcessableIds.length; i < len; i++) {
    const tid = allProcessableIds[i];
    const materials = materialMap.get(tid);
    const typeInfo = typeMap.get(tid) || {};

    if (!materials) continue;

    let meltValue = 0.0;
    const portionSize = typeInfo.portionSize || typeInfo.portion || 1;

    for (let j = 0, mLen = materials.length; j < mLen; j++) {
      const mat = materials[j];
      const qtyPerUnit = (mat.qty * efficiency) / portionSize;
      const priceObj = mineralPriceMap.get(Number(mat.matID));
      const price = (priceObj && typeof priceObj.raw === 'number') ? priceObj.raw : 0.0;

      meltValue += (qtyPerUnit * price);
    }

    const rawCostObj = costMap.get(tid);
    const marketCost = (typeof rawCostObj === 'object' && rawCostObj !== null) ? (rawCostObj.raw || 0.0) : (Number(rawCostObj) || 0.0);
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

  // 4. SORT IN MEMORY BY MARGIN % DESCENDING
  outputRows.sort((a, b) => b[5] - a[5]);

  const finalPayload = [
    ["Type ID", "Item Name", "Market Cost", "Melt Value", "Profit", "Margin %", "Updated"],
    ...outputRows
  ];

  // 5. SURGICAL SHEET WRITE (THE FIX)
  const SHEET_NAME = "Reprocessed_Material_Values";
  const RANGE_NAME = "NR_REPRO_VALUE_TABLE";
  let outSheet = ss.getSheetByName(SHEET_NAME) || ss.insertSheet(SHEET_NAME);

  const payloadRows = finalPayload.length;
  const payloadCols = finalPayload[0].length;
  const currentRows = outSheet.getMaxRows();

  // Resize canvas strictly to the payload size (prevents thrashing and bloat)
  if (currentRows < payloadRows) {
    outSheet.insertRowsAfter(currentRows, payloadRows - currentRows);
  } else if (currentRows > payloadRows + 50) {
    outSheet.deleteRows(payloadRows + 1, currentRows - payloadRows);
  }

  // Atomic Overwrite. No clearContents() which triggers full sheet UI recalculations.
  const targetRange = outSheet.getRange(1, 1, payloadRows, payloadCols);
  targetRange.setValues(finalPayload);

  // 6. SAFE NAMED RANGE ASSIGNMENT
  const existingRange = ss.getNamedRanges().find(r => r.getName() === RANGE_NAME);
  if (existingRange) {
    existingRange.setRange(targetRange);
  } else {
    ss.setNamedRange(RANGE_NAME, targetRange);
  }

  const totalTimeSec = ((Date.now() - start) / 1000).toFixed(1);
  LOG.info(`Done: ${outputRows.length} items processed and written in ${totalTimeSec}s.`);
}

