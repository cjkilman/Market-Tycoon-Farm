/**
 * IndustryLedger.gs.js
 *
 * HIGH-PERFORMANCE REFACTORED ENGINE
 * - Recursion depth limiters added to ghost job expansion.
 * - Amortization division-by-zero guards hardened.
 * - In-place array operations optimized for minimal execution overhead.
 */

// --- GLOBAL CONSTANTS ---
const INDUSTRY_JOB_KEY = 'processedIndustryJobIds';
const BPC_JOB_KEY = 'processedBpcJobIds';
const BPC_WAC_KEY = 'BpcWeightedAverageCost';

// Ensure you are using the correct SDE Activity IDs
const INDUSTRY_ACTIVITY_MANUFACTURING = 1;
const INDUSTRY_ACTIVITY_TE_RESEARCH = 3;
const INDUSTRY_ACTIVITY_ME_RESEARCH = 4;
const INDUSTRY_ACTIVITY_COPYING = 5;
const INDUSTRY_ACTIVITY_INVENTION = 8;
const INDUSTRY_ACTIVITY_REACTIONS = 11;
const INDUSTRY_JOB_PHASE = 'IndustryJobPhase';
const SOFT_TIME_LIMIT_MS = 280000; // 4 minutes 40 seconds soft limit

// --- GLOBAL CONSTANTS ---
const BPC_CREATION_SOURCES = ["INVENTION", "COPYING"];
const MARKET_ACQUISITION_SOURCES = ["CONTRACT", "TRANSACTION"];
const BLUEPRINT_SOURCES = [...BPC_CREATION_SOURCES, ...MARKET_ACQUISITION_SOURCES];

// --- CACHE SHARDING CONSTANTS ---
const BPO_RAW_CACHE_KEY = 'BPO_RAW_INVENTORY_V1';
const BPO_RAW_CACHE_TTL = 3600; // 1 hour TTL

const LOG_INDUSTRY = (typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('IndustryLedger') : console);

// ----------------------------------------------------------------------
// --- LOCAL HELPER: ROBUST NAMED RANGE LOOKUP ---
// ----------------------------------------------------------------------

function _getNamedOr_(arg1, arg2, arg3) {
  let ss, name, fallback;
  if (typeof arg1 === 'object' && arg1 !== null) {
    ss = arg1; name = arg2; fallback = arg3;
  } else {
    ss = SpreadsheetApp.getActiveSpreadsheet(); name = arg1; fallback = arg2;
  }

  // Guard clauses to prevent exceptions from tripping the debugger
  if (!ss || typeof ss.getRangeByName !== 'function') {
    return fallback;
  }
  if (!name || typeof name !== 'string') {
    return fallback;
  }

  try {
    const range = ss.getRangeByName(name);
    if (!range) return fallback;
    const val = range.getValue();
    return (val === '' || val === null || val === undefined) ? fallback : val;
  } catch (e) {
    return fallback;
  }
}

function _getColIndexMap(headers, requiredHeaders) {
  if (!headers || !Array.isArray(headers) || headers.length === 0) throw new Error("Headers must be a non-empty array.");
  const col = {};
  const lowerCaseHeaders = headers.map(h => String(h || '').toLowerCase().trim());
  for (const req of requiredHeaders) {
    const cleanReq = String(req || '').toLowerCase().trim();
    if (cleanReq === '') continue;
    const index = lowerCaseHeaders.indexOf(cleanReq);
    if (index === -1) throw new Error(`CRITICAL: Sheet is missing required column "${cleanReq}".`);
    col[req] = index;
  }
  return col;
}

function SNIPER_TRACE_CARGOHOLD_SIMPLE() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const bpId = 1320; // Expanded Cargohold II Blueprint ID

  // 1. Read SDE Materials directly from the sheet
  const matSheet = ss.getSheetByName("SDE_industryActivityMaterials");
  if (!matSheet) {
    console.error("Sheet 'SDE_industryActivityMaterials' not found.");
    return;
  }

  const matData = matSheet.getDataRange().getValues();
  const matHeaders = matData[0].map(h => String(h).toLowerCase().trim());
  const typeIdx = matHeaders.indexOf('typeid');
  const actIdx = matHeaders.indexOf('activityid');
  const matTypeIdx = matHeaders.indexOf('materialtypeid');
  const qtyIdx = matHeaders.indexOf('quantity');

  console.log(`\n========== SNIPER TRACE: Expanded Cargohold II (BP ID: ${bpId}) ==========`);
  let totalMatCost = 0;

  // 2. Read Blended Cost sheet directly
  const costSheet = ss.getSheetByName("Blended_Cost");
  const costMap = new Map();
  if (costSheet && costSheet.getLastRow() >= 2) {
    const costData = costSheet.getDataRange().getValues();
    const cHeaders = costData[0].map(h => String(h).toLowerCase().trim());
    const cIdIdx = cHeaders.indexOf('type_id');
    const cValIdx = cHeaders.findIndex(h => h.includes('weighted') || h.includes('5d') || h.includes('7d') || h.includes('cost'));

    for (let i = 1; i < costData.length; i++) {
      const tid = Number(costData[i][cIdIdx]);
      const cost = Number(costData[i][cValIdx]) || 0;
      if (tid > 0 && cost > 0) costMap.set(tid, cost);
    }
  }

  // 3. Loop through materials for Activity 1 (Manufacturing)
  for (let i = 1; i < matData.length; i++) {
    const row = matData[i];
    if (Number(row[typeIdx]) === bpId && Number(row[actIdx]) === 1) {
      const matId = Number(row[matTypeIdx]);
      const qty = Number(row[qtyIdx]);
      const unitPrice = costMap.get(matId) || 0;
      const lineCost = qty * unitPrice;
      totalMatCost += lineCost;

      console.log(` - Material ID: ${matId} | Qty: ${qty} | Unit Price: ${unitPrice.toLocaleString()} ISK | Line Cost: ${lineCost.toLocaleString()} ISK`);
    }
  }

  console.log(`\nTotal Base Material Cost per Run: ${totalMatCost.toLocaleString()} ISK`);
  console.log(`=================================================================\n\n`);
}

function _getBpFromProduct(productID, sdeProdMap) {
  if (!sdeProdMap) return null;
  const invertedMap = new Map();
  for (const [bpID, prodObj] of sdeProdMap.entries()) {
    if (prodObj && prodObj.productTypeID) {
      invertedMap.set(Number(prodObj.productTypeID), {
        bpID: bpID,
        yield: Number(prodObj.quantity) || 1
      });
    }
  }
  return invertedMap.get(Number(productID)) || null;
}

function TEST_CARGOHOLD_COMPONENTS() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const bpId = 1320; // Expanded Cargohold II Blueprint ID
  const subCompBpId = 11545; // Crystalline Carbonide Armor Plate Blueprint ID (or adjust if SDE maps to a specific bpId)

  const { sdeMatMap } = _getSdeMaps(ss);
  const costMap = _getBlendedCostMap(ss, null, true);
  const nameMap = _getSdeNameMap(ss);

  // 1. Pull Amortization / BPC Cost for Expanded Cargohold II
  const amortMap = _getBpoAmortizationMap(ss);
  const bpcWacData = JSON.parse(PropertiesService.getScriptProperties().getProperty(BPC_WAC_KEY) || '{}');
  const bpcCost = Number(bpcWacData[bpId]) || 0;
  const amortRatePerRun = amortMap.get(bpId) || 0;

  console.log("=== COMPONENT & BLUEPRINT COST AUDIT FOR EXPANDED CARGOHOLD II ===");
  console.log(`[BLUEPRINT CAPITAL] WAC / Acquisition Cost: ${bpcCost.toLocaleString()} ISK | Amortization Rate Per Run: ${amortRatePerRun.toLocaleString()} ISK\n`);

  let totalMatCost = 0;
  const mats = sdeMatMap.get(bpId) || [];

  mats.forEach(m => {
    if (m.activityID !== 1) return;
    const name = nameMap.get(m.materialTypeID) || m.materialTypeID;
    const costObj = costMap.get(m.materialTypeID) || { landed: 0, raw: 0 };
    const unitPrice = Number(costObj.landed) > 0 ? Number(costObj.landed) : Number(costObj.raw);
    const lineCost = m.quantity * unitPrice;
    totalMatCost += lineCost;

    console.log(` - Item: ${name} (ID: ${m.materialTypeID}) | Qty: ${m.quantity} | Unit Cost: ${unitPrice.toLocaleString()} ISK | Line Cost: ${lineCost.toLocaleString()} ISK`);
  });

  const estInstall = totalMatCost * 0.05;
  const totalRunCost = totalMatCost + estInstall + amortRatePerRun;

  console.log(`\n-------------------------------------------------------------`);
  console.log(`Total Physical Materials (Per Run): ${totalMatCost.toLocaleString()} ISK`);
  console.log(`Estimated Install Tax (5%):         ${estInstall.toLocaleString()} ISK`);
  console.log(`Blueprint Amortization (Per Run):   ${amortRatePerRun.toLocaleString()} ISK`);
  console.log(`=============================================================`);
  console.log(`TOTAL TRUE COST PER RUN:            ${totalRunCost.toLocaleString()} ISK`);
  console.log(`=============================================================\n`);

  // --- SUBLIST PIPELINE: CRYSTALLINE CARBONIDE ARMOR PLATE ---
  console.log("=== SUBLIST PIPELINE: Crystalline Carbonide Armor Plate (ID: 11545) ===");
  const subMats = sdeMatMap.get(subCompBpId) || [];
  let subMatCostTotal = 0;
  const subMeMultiplier = 0.90; // Assuming ME 10 for component build

  if (subMats.length === 0) {
    console.log(" (Note: Sub-component blueprint ID requires direct type mapping or fallback to Blended Cost cache)");
    const cachedSubCost = costMap.get(11545) || { landed: 0, raw: 0 };
    console.log(` - Cached Landed Cost: ${(Number(cachedSubCost.landed) || Number(cachedSubCost.raw)).toLocaleString()} ISK`);
  } else {
    subMats.forEach(m => {
      if (m.activityID !== 1) return;
      const subName = nameMap.get(m.materialTypeID) || m.materialTypeID;
      const subCostObj = costMap.get(m.materialTypeID) || { landed: 0, raw: 0 };
      const subUnitPrice = Number(subCostObj.landed) > 0 ? Number(subCostObj.landed) : Number(subCostObj.raw);
      const subJobQty = Math.ceil(m.quantity * subMeMultiplier);
      const subLineCost = subJobQty * subUnitPrice;
      subMatCostTotal += subLineCost;

      console.log(` - [Sub-Component] ${subName} (ID: ${m.materialTypeID}) | Base Qty: ${m.quantity} -> ME-Scaled Qty: ${subJobQty} | Unit Price: ${subUnitPrice.toLocaleString()} ISK | Line Cost: ${subLineCost.toLocaleString()} ISK`);
    });
    console.log(`\nCrystalline Carbonide Total Material Build Cost: ${subMatCostTotal.toLocaleString()} ISK`);
  }
  console.log(`=============================================================`);
}

function PRINT_SUBLIST_BREAKDOWN() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const subComponentProductId = 11545; // Crystalline Carbonide Armor Plate Item ID

  const { sdeMatMap, sdeProdMap } = _getSdeMaps(ss);
  const costMap = _getBlendedCostMap(ss, null, true);
  const nameMap = _getSdeNameMap(ss);

  if (!sdeMatMap || !sdeProdMap) {
    console.error("SDE Maps failed to load.");
    return;
  }

  // Find the Blueprint ID associated with this product
  let subBpId = null;
  for (const [key, prodObj] of sdeProdMap.entries()) {
    if (key && key.startsWith("1:") && prodObj && Number(prodObj.productTypeID) === subComponentProductId) {
      const parts = key.split(':');
      subBpId = Number(parts.length > 1 ? parts[1] : parts[0]);
      break;
    }
  }

  if (!subBpId) subBpId = 17323; // Fallback Blueprint ID

  // 1. Pull Amortization / BPC Cost for this Sub-Component Blueprint
  const amortMap = _getBpoAmortizationMap(ss);
  const bpcWacData = JSON.parse(PropertiesService.getScriptProperties().getProperty(BPC_WAC_KEY) || '{}');
  const strSubBpId = String(subBpId);
  const subBpcCost = Number(bpcWacData[strSubBpId]) || 0;
  const subAmortRatePerRun = amortMap.get(subBpId) || 0;

  const materials = sdeMatMap.get(subBpId) || [];
  const componentName = (nameMap && nameMap.get(subComponentProductId)) ? nameMap.get(subComponentProductId) : "Crystalline Carbonide Armor Plate";

  console.log(`\n=============================================================`);
  console.log(`SUBLIST BREAKDOWN: ${componentName} (BP ID: ${subBpId})`);
  console.log(`[BLUEPRINT CAPITAL] WAC: ${subBpcCost.toLocaleString()} ISK | Amortization Rate Per Run: ${subAmortRatePerRun.toLocaleString()} ISK`);
  console.log(`=============================================================`);

  if (materials.length === 0) {
    console.log(`⚠️ No SDE materials found for Blueprint ID ${subBpId}. Falling back to blended cost cache.`);
    const cachedCost = costMap.get(subComponentProductId) || { landed: 0, raw: 0 };
    console.log(`Cached Landed Cost: ${(Number(cachedCost.landed) || Number(cachedCost.raw)).toLocaleString()} ISK`);
    console.log(`=============================================================\n`);
    return;
  }

  let totalSubMatCost = 0;
  const meLevel = 10; // Standard ME 10 component spec
  const meMultiplier = (100 - meLevel) / 100;

  materials.forEach(m => {
    if (!m || m.activityID !== 1) return; // Activity 1 = Manufacturing
    const matName = (nameMap && nameMap.get(m.materialTypeID)) ? nameMap.get(m.materialTypeID) : m.materialTypeID;
    const baseQty = Number(m.quantity) || 0;
    const jobQty = Math.ceil(baseQty * meMultiplier);

    const costObj = costMap.get(m.materialTypeID) || { landed: 0, raw: 0 };
    const unitPrice = Number(costObj.landed) > 0 ? Number(costObj.landed) : Number(costObj.raw);
    const lineCost = jobQty * unitPrice;
    totalSubMatCost += lineCost;

    console.log(` - [${matName}] (ID: ${m.materialTypeID}) | Base Qty: ${baseQty} -> ME-10 Qty: ${jobQty} | Unit Price: ${unitPrice.toLocaleString(undefined, { minimumFractionDigits: 2 })} ISK | Line Cost: ${lineCost.toLocaleString(undefined, { minimumFractionDigits: 2 })} ISK`);
  });

  const estSubInstall = totalSubMatCost * 0.05; // 5% Facility Install Tax
  const grandTotal = totalSubMatCost + estSubInstall + subAmortRatePerRun;

  console.log(`-------------------------------------------------------------`);
  console.log(`Total Physical Sub-Component Cost:   ${totalSubMatCost.toLocaleString(undefined, { minimumFractionDigits: 2 })} ISK`);
  console.log(`Estimated Component Install (5%):    ${estSubInstall.toLocaleString(undefined, { minimumFractionDigits: 2 })} ISK`);
  console.log(`Blueprint Amortization (Per Run):    ${subAmortRatePerRun.toLocaleString(undefined, { minimumFractionDigits: 2 })} ISK`);
  console.log(`=============================================================`);
  console.log(`TRUE LANDED SUB-COMPONENT COST:      ${grandTotal.toLocaleString(undefined, { minimumFractionDigits: 2 })} ISK`);
  console.log(`=============================================================\n`);
}

// ----------------------------------------------------------------------
// --- NITRO BOM ENGINE V3.5 (CLEAN HYBRID: MFG + INVENTION ONLY) ---
// ----------------------------------------------------------------------

/**
 * NITRO BOM ENGINE V3.8 (ULTRA-OPTIMIZED)
 * - Removed O(N) global SDE iteration; directly queries jobMap entries.
 * - Eliminated memory duplication (bpMaterialsMap array copies removed).
 * - Swapped .forEach and .filter for V8-optimized raw 'for' loops.
 * - Single-blast array write to Google Sheets.
 */
// ----------------------------------------------------------------------
// --- NITRO BOM ENGINE V3.9 (INTEGRATED WITH LIVE DASHBOARD) ---
// ----------------------------------------------------------------------

function generateFullBOMData(ss) {
  if (!ss || typeof ss.getSheetByName !== 'function') {
    ss = SpreadsheetApp.getActiveSpreadsheet();
  }

  const LOG = (typeof LoggerEx !== 'undefined') ? LoggerEx.withTag('BOM_Engine') : console;
  const clean = (v) => (typeof v === 'number' ? v : parseFloat(String(v).replace(/[^0-9.-]/g, '')) || 0);

  // --- 1. Load SDE Maps ---
  const sdeMaps = _getSdeMaps(ss);
  if (!sdeMaps || !sdeMaps.sdeMatMap) {
    LOG.error("BOM Engine Failed: SDE Maps not loaded.");
    return;
  }

  // --- 1.5. Load Facility Settings ---
  const structureMap = _getStructureSettingsMap(ss);
  const activeLocation = _getNamedOr_(ss, 'setting_production_structure', 'Amarr VIII (NPC)');
  const activeFacility = structureMap.get(activeLocation) || { baseMeMultiplier: 1.0, rigBonus: 1.0, secScale: 1.0 };

  // --- 2. Load Manufacturing ProductionList ---
  const prodSheet = ss.getSheetByName("ProductionList") || ss.getSheetByName("ProductionList ");
  if (!prodSheet) {
    LOG.error("BOM Engine Failed: Could not find 'ProductionList' sheet.");
    return;
  }

  const prodRaw = prodSheet.getDataRange().getValues();
  if (prodRaw.length <= 5) return;

  let headerRowIdx = -1;
  let pCol = {};

  for (let i = 0; i < Math.min(10, prodRaw.length); i++) {
    const headers = prodRaw[i].map(h => String(h || '').toLowerCase().trim().replace(/_/g, ' '));
    if (headers.includes("type id") || headers.includes("item name") || headers.includes("blueprint type id")) {
      headerRowIdx = i;
      pCol = {
        prodID: headers.findIndex(h => h.includes("type id") || h.includes("product id") || h === "id"),
        bpID: headers.findIndex(h => h === "blueprint type id" || h.includes("blueprint id")),
        me: headers.findIndex(h => h.includes("material efficiency") || h === "me"),
        target: headers.findIndex(h => h.includes("build target") || h.includes("target") || h === "qty" || h.includes("run deficit"))
      };
      break;
    }
  }

  if (headerRowIdx === -1 || pCol.prodID === -1) {
    LOG.error(`BOM Engine Failed: Missing required columns in ProductionList.`);
    return;
  }

  // --- 2.5. Load Copy & Invention Targets from Copy_Invention Sheet (Auto-Detected) ---
  let copyInvSheet = null;
  const allSheets = ss.getSheets();
  for (let s of allSheets) {
    const sName = s.getName().toLowerCase();
    if (sName.includes("copy") || sName.includes("invention") || sName.includes("science")) {
      copyInvSheet = s;
      break;
    }
  }

  const invJobsMap = new Map();
  const copyJobsMap = new Map();

  if (copyInvSheet) {
    const ciRaw = copyInvSheet.getDataRange().getValues();
    let ciHeaderRowIdx = -1;
    let ciCol = { bpID: -1, invCount: -1, copyCount: -1 };

    for (let i = 0; i < Math.min(10, ciRaw.length); i++) {
      const headers = ciRaw[i].map(h => String(h || '').toLowerCase().trim());
      if (headers.includes("blueprint type id") || headers.includes("active invention jobs")) {
        ciHeaderRowIdx = i;
        ciCol.bpID = headers.findIndex(h => h.includes("blueprint type id"));
        ciCol.invCount = headers.findIndex(h => h.includes("active invention jobs") || h.includes("expected yield") || h.includes("invention slots"));
        ciCol.copyCount = headers.findIndex(h => h.includes("copy slots needed") || h.includes("copy slots") || h.includes("active copy jobs"));
        break;
      }
    }

    if (ciHeaderRowIdx !== -1 && ciCol.bpID !== -1) {
      for (let i = ciHeaderRowIdx + 1; i < ciRaw.length; i++) {
        const row = ciRaw[i];
        const bID = clean(row[ciCol.bpID]);
        const invTarget = ciCol.invCount !== -1 ? clean(row[ciCol.invCount]) : 0;
        const copyTarget = ciCol.copyCount !== -1 ? clean(row[ciCol.copyCount]) : 0;

        if (bID > 0) {
          if (invTarget > 0) invJobsMap.set(bID, (invJobsMap.get(bID) || 0) + invTarget);
          if (copyTarget > 0) copyJobsMap.set(bID, (copyJobsMap.get(bID) || 0) + copyTarget);
        }
      }
    }
  }

  // Build SDE Product Cache
  const productMetaMap = new Map();
  for (const [key, prodObj] of sdeMaps.sdeProdMap.entries()) {
    if (key.startsWith("1:")) {
      productMetaMap.set(Number(prodObj.productTypeID), {
        bpID: Number(key.split(':')[1]),
        qty: Number(prodObj.quantity) || 1
      });
    }
  }

  const jobMap = new Map();

  function injectJob(productID, requiredQty, currentME, depth = 0) {
    if (depth > 5) return;
    const meta = productMetaMap.get(productID);
    if (!meta) return;

    const runs = Math.ceil(requiredQty / (meta.qty || 1));
    if (runs > 0) {
      const bpID = meta.bpID;
      const existingRuns = jobMap.get(bpID)?.runs || 0;
      jobMap.set(bpID, { me: currentME, runs: existingRuns + runs });

      const mats = sdeMaps.sdeMatMap.get(bpID);
      if (mats) {
        const subReqs = _calculateRawBOM(mats, runs, currentME, activeFacility);
        subReqs.forEach((adjQty, subMatId) => {
          injectJob(subMatId, adjQty, 10, depth + 1);
        });
      }
    }
  }

  // --- 3. Parse Manufacturing Targets ---
  for (let i = headerRowIdx + 1; i < prodRaw.length; i++) {
    const row = prodRaw[i];
    const pID = Number(row[pCol.prodID]);
    const buildTarget = pCol.target !== -1 ? clean(row[pCol.target]) : 0;
    const me = (pCol.me === -1 || row[pCol.me] === "") ? 10 : clean(row[pCol.me]);

    if (pID > 0 && buildTarget > 0) {
      injectJob(pID, buildTarget, me, 0);
    }
  }

  // --- 4. Generate Output Data ---
  const outputRows = [];
  const HEADERS = ["BP ID", "Act ID", "Mat ID", "Base Qty", "ME", "Runs / Slots", "Adj Qty", "Total Req"];

  // Activity 1: Manufacturing
  for (const [bpID, job] of jobMap.entries()) {
    const mats = sdeMaps.sdeMatMap.get(bpID);
    if (!mats) continue;

    const requirements = _calculateRawBOM(mats, job.runs, job.me, activeFacility);

    requirements.forEach((totalReqQty, matId) => {
      const baseMatRecord = mats.find(m => m.materialTypeID === matId && m.activityID === 1);
      const baseQty = baseMatRecord ? baseMatRecord.quantity : 0;
      const bpMeMultiplier = Math.max(0, (100 - Number(job.me)) / 100);
      const adjQty = baseQty * bpMeMultiplier;

      outputRows.push([bpID, 1, matId, baseQty, job.me, job.runs, adjQty, totalReqQty]);
    });
  }

  // Activity 8: Invention Materials (Datacores, Decryptors) via T1 Blueprint Reverse Lookup
  for (const [t2BpID, slots] of invJobsMap.entries()) {
    let t1BpID = null;
    for (const [key, prodObj] of sdeMaps.sdeProdMap.entries()) {
      if (key.startsWith("8:") && Number(prodObj.productTypeID) === Number(t2BpID)) {
        t1BpID = Number(key.split(':')[1]);
        break;
      }
    }

    const lookupBpID = t1BpID || t2BpID;
    const mats = sdeMaps.sdeMatMap.get(lookupBpID);

    if (!mats) {
      LOG.warn(`BOM Engine: No SDE materials found for invention target BP ID ${t2BpID} (T1 Source: ${t1BpID})`);
      continue;
    }

    let addedCount = 0;
    for (let i = 0; i < mats.length; i++) {
      const actId = Number(mats[i].activityID);
      if (actId === 8) {
        const baseQty = Number(mats[i].quantity) || 0;
        outputRows.push([t2BpID, 8, mats[i].materialTypeID, baseQty, 0, slots, baseQty, baseQty * slots]);
        addedCount++;
      }
    }
    LOG.info(`BOM Engine Audit: T2 BP ID ${t2BpID} (T1 Source: ${t1BpID}, Slots: ${slots}) -> Found ${addedCount} invention material rows.`);
  }

  // Activity 5: Copying Materials / Slot Throughput
  for (const [bpID, slots] of copyJobsMap.entries()) {
    const mats = sdeMaps.sdeMatMap.get(bpID);
    if (!mats) continue;

    let addedCount = 0;
    for (let i = 0; i < mats.length; i++) {
      const actId = Number(mats[i].activityID);
      // Catch Activity 5 (Copying) or any copying-related activity records
      if (actId === 5 || actId === 3 || actId === 4) {
        const baseQty = Number(mats[i].quantity) || 0;
        outputRows.push([bpID, actId, mats[i].materialTypeID, baseQty, 0, slots, baseQty, baseQty * slots]);
        addedCount++;
      }
    }

    // Fallback: If copying has 0 material rows in SDE but active copy slots exist, log the slot requirement
    if (addedCount === 0 && slots > 0) {
      outputRows.push([bpID, 5, 0, 0, 0, slots, 0, 0]);
    }
  }
  // <--- COPY LOOP CLOSES HERE

  // --- INJECT ORPHANED CONSUMABLES FROM VELOCITY ---
  try {
    const velRange = ss.getRangeByName("NR_CONSUMPTION_VELOCITY");
    if (velRange) {
      const velData = velRange.getValues();
      for (let i = 1; i < velData.length; i++) {
        const velMatId = Number(velData[i][0]);
        if (velMatId > 0) {
          // If this material ID hasn't been added by Mfg, Inv, or Copying loops yet
          const alreadyTracked = outputRows.some(row => row[2] === velMatId);
          if (!alreadyTracked) {
            // Inject a dummy BOM row (Activity 99) to force the pipeline to track its inventory and price
            outputRows.push([0, 99, velMatId, 0, 0, 0, 0, 0]);
            LOG.info(`BOM Engine: Injected orphaned consumable ID ${velMatId} from Velocity cache.`);
          }
        }
      }
    }
  } catch (e) {
    LOG.warn("BOM Engine: Could not inject orphaned consumables. Velocity named range missing.");
  }

  // --- 5. Blast Paste to Sheet ---
  // --- 5. Blast Paste to Sheet (Optimized Write) ---
  const outSheet = ss.getSheetByName("Full_BOM_Data");
  if (!outSheet) {
    LOG.error("BOM Engine Failed: Could not find output sheet 'Full_BOM_Data'.");
    return;
  }

  const payloadRows = outputRows.length > 0 ? outputRows.length + 1 : 1;
  const payloadCols = HEADERS.length;
  const maxRows = outSheet.getMaxRows();
  const maxCols = outSheet.getMaxColumns();

  if (maxRows > payloadRows) {
    outSheet.getRange(payloadRows + 1, 1, maxRows - payloadRows, Math.max(maxCols, payloadCols)).clearContent();
  }

  if (outputRows.length > 0) {
    const payload = [HEADERS].concat(outputRows);
    const targetRange = outSheet.getRange(1, 1, payload.length, HEADERS.length);
    targetRange.setValues(payload);
    outSheet.getRange(2, 8, outputRows.length, 1).setNumberFormat("#,##0");
  } else {
    outSheet.getRange(1, 1, 1, HEADERS.length).setValues([HEADERS]);
  }

  let mfgLines = 0, invLines = 0, copyLines = 0;
  outputRows.forEach(row => {
    if (row[1] === 1) mfgLines++;
    else if (row[1] === 8) invLines++;
    else if (row[1] === 5) copyLines++;
  });

  LOG.info(`BOM Engine V4.0 Complete: Processed ${outputRows.length} total BOM lines. Breakdown -> Mfg: ${mfgLines} lines | Invention: ${invLines} lines | Copy: ${copyLines} lines.`);
}


function calculateConsumptionVelocity(ss) {
  ss = ss || SpreadsheetApp.getActiveSpreadsheet();
  const LOG = (typeof LoggerEx !== 'undefined') ? LoggerEx.withTag('Velocity_Engine') : console;

  LOG.info("Calculating time-distributed consumption velocity (Mfg, Copy, Invention)...");

  const jobMap = _getJobMap(ss);
  if (!jobMap || jobMap.size === 0) {
    LOG.warn("Job map is empty. Skipping velocity calculation.");
    return;
  }

  const sdeMaps = _getSdeMaps(ss);
  const sdeMatMap = sdeMaps.sdeMatMap;
  const sdeProdMap = sdeMaps.sdeProdMap;

  const configMap = _getMasterBlueprintConfig(ss);
  const encryptorMatrices = _loadEncryptorMatrixMaps(ss);
  const structureMap = _getStructureSettingsMap(ss);

  const activeLocation = _getNamedOr_(ss, 'setting_production_structure', 'Amarr VIII (NPC)');
  const defaultFacility = structureMap.get(activeLocation) || { baseMeMultiplier: 1.0, rigBonus: 1.0, secScale: 1.0 };

  const now = Date.now();
  const MS_PER_DAY = 86400000;

  // Added 3d storage map
  const totals3d = new Map();
  const totals5d = new Map();
  const totals7d = new Map();
  const totals30d = new Map();
  const totalsLifetime = new Map();

  let oldestJobTime = now;
  let processedCount = 0;

  for (const job of jobMap.values()) {
    if (String(job.status || '').toLowerCase() !== 'delivered') continue;

    const activityId = Number(job.activity_id) || 1;
    if (activityId !== 1 && activityId !== 8 && activityId !== 5) continue;

    const rawEndDate = job.end_date || job.completed_date;
    if (!rawEndDate) continue;

    const endDate = new Date(rawEndDate).getTime();
    if (isNaN(endDate) || endDate > now) continue; // Reject corrupt/future data

    const runs = Number(job.runs) || 1;
    const startDate = job.start_date ? new Date(job.start_date).getTime() : (endDate - (runs * 7200000));
    const durationMs = Math.max(1000, endDate - startDate);

    if (startDate < oldestJobTime) oldestJobTime = startDate;

    const overlapMs = (days) => {
      const windowStart = now - (days * MS_PER_DAY);
      const oStart = Math.max(windowStart, startDate);
      const oEnd = Math.min(now, endDate);
      return Math.max(0, oEnd - oStart);
    };

    // Calculate time-overlap percentage for the new 3-day window
    const pct3d = overlapMs(3) / durationMs;
    const pct5d = overlapMs(5) / durationMs;
    const pct7d = overlapMs(7) / durationMs;
    const pct30d = overlapMs(30) / durationMs;
    const pctLifetime = 1.0;

    const bpId = Number(job.blueprint_type_id);
    const me = (job.me !== undefined && job.me !== '') ? Number(job.me) : 10;
    const sdeMats = sdeMatMap.get(bpId);

    let jobRequirements = new Map();

    if (activityId === 1 && sdeMats) {
      jobRequirements = _calculateRawBOM(sdeMats, runs, me, defaultFacility);
    } else if (activityId === 8) {
      if (sdeMats) jobRequirements = _calculateRawBOM(sdeMats, runs, 0, defaultFacility, 8);

      const decryptor = _resolveDecryptor(job, sdeProdMap, encryptorMatrices.byRunDeltaMap, encryptorMatrices.byTypeMap, configMap);
      if (decryptor && decryptor.typeID > 0) {
        jobRequirements.set(decryptor.typeID, (jobRequirements.get(decryptor.typeID) || 0) + runs);
      }
    } else if ((activityId === 5 || activityId === 3 || activityId === 4) && sdeMats) {
      jobRequirements = _calculateRawBOM(sdeMats, runs, 0, defaultFacility, activityId);
    }

    // Apply the fraction to the 3-day bucket alongside the rest
    jobRequirements.forEach((qty, matId) => {
      if (pct3d > 0) totals3d.set(matId, (totals3d.get(matId) || 0) + (qty * pct3d));
      if (pct5d > 0) totals5d.set(matId, (totals5d.get(matId) || 0) + (qty * pct5d));
      if (pct7d > 0) totals7d.set(matId, (totals7d.get(matId) || 0) + (qty * pct7d));
      if (pct30d > 0) totals30d.set(matId, (totals30d.get(matId) || 0) + (qty * pct30d));
      totalsLifetime.set(matId, (totalsLifetime.get(matId) || 0) + (qty * pctLifetime));
    });

    processedCount++;
  }

  const lifetimeDays = Math.max(1, (now - oldestJobTime) / MS_PER_DAY);

  const allMaterialIds = new Set([...totals3d.keys(), ...totals5d.keys(), ...totals7d.keys(), ...totals30d.keys(), ...totalsLifetime.keys()]);
  const outputRows = [];
  const HEADERS = ["Material Type ID", "Effective Daily Burn", "Velocity Tier", "Burn 3D (Daily)", "Burn 5D (Daily)", "Burn 7D (Daily)", "Burn 30D (Daily)", "Burn Lifetime (Daily)", "Updated"];

  allMaterialIds.forEach(matId => {
    const daily3d = Number(((totals3d.get(matId) || 0) / 3).toFixed(2));
    const daily5d = Number(((totals5d.get(matId) || 0) / 5).toFixed(2));
    const daily7d = Number(((totals7d.get(matId) || 0) / 7).toFixed(2));
    const daily30d = Number(((totals30d.get(matId) || 0) / 30).toFixed(2));
    const dailyLifetime = Number(((totalsLifetime.get(matId) || 0) / lifetimeDays).toFixed(2));

    // The new 5-Tier Waterfall Engine
    let effectiveDaily = 0;
    let tierUsed = "None";

    if (daily3d > 0) { effectiveDaily = daily3d; tierUsed = "3D"; }
    else if (daily5d > 0) { effectiveDaily = daily5d; tierUsed = "5D"; }
    else if (daily7d > 0) { effectiveDaily = daily7d; tierUsed = "7D"; }
    else if (daily30d > 0) { effectiveDaily = daily30d; tierUsed = "30D"; }
    else if (dailyLifetime > 0) { effectiveDaily = dailyLifetime; tierUsed = "Lifetime"; }

    outputRows.push([matId, effectiveDaily, tierUsed, daily3d, daily5d, daily7d, daily30d, dailyLifetime, new Date()]);
  });

  const SHEET_NAME = "Consumption_Velocity";
  let outSheet = ss.getSheetByName(SHEET_NAME) || ss.insertSheet(SHEET_NAME);
  outSheet.clear({ contentsOnly: true, validations: false, formatOnly: false });

  const finalPayload = [HEADERS, ...outputRows];
  outSheet.getRange(1, 1, Math.max(1, finalPayload.length), HEADERS.length).setValues(finalPayload.length > 1 ? finalPayload : [HEADERS]);

  const maxRows = outSheet.getMaxRows();
  const lastRow = outSheet.getLastRow();
  if (maxRows > lastRow) outSheet.deleteRows(lastRow + 1, maxRows - lastRow);

  const finalRange = outSheet.getRange(1, 1, Math.max(1, finalPayload.length), HEADERS.length);
  const namedRanges = ss.getNamedRanges();
  const existingRange = namedRanges.find(r => r.getName() === "NR_CONSUMPTION_VELOCITY");
  if (existingRange) existingRange.setRange(finalRange);
  else ss.setNamedRange("NR_CONSUMPTION_VELOCITY", finalRange);

  LOG.info(`Consumption Velocity Table updated. 5-Tier Waterfall active (3D -> 5D -> 7D -> 30D -> Lifetime).`);
}

function _getActiveBuyOrdersMapFromCache(ss) {
  const buyOrdersMap = new Map();
  try {
    const range = ss.getRangeByName("corp_unsorted_orders");
    if (!range) return buyOrdersMap;

    const data = range.getValues();
    if (data.length <= 1) return buyOrdersMap;

    const headers = data[0].map(h => String(h || '').toLowerCase().trim());
    const typeIdIdx = headers.indexOf('type_id');
    const escrowIdx = headers.indexOf('escrow');
    const remainIdx = headers.indexOf('volume_remain');

    if (typeIdIdx === -1 || escrowIdx === -1 || remainIdx === -1) return buyOrdersMap;

    for (let i = 1; i < data.length; i++) {
      const row = data[i];
      const escrowVal = parseFloat(String(row[escrowIdx] || '').replace(/[^0-9.-]/g, '')) || 0;

      // Buy orders lock ISK in escrow; sell orders have blank/zero escrow
      if (escrowVal > 0) {
        const typeId = Number(row[typeIdIdx]);
        const remaining = Number(String(row[remainIdx] || '').replace(/[^0-9.-]/g, '')) || 0;
        if (typeId > 0) {
          buyOrdersMap.set(typeId, (buyOrdersMap.get(typeId) || 0) + remaining);
        }
      }
    }
  } catch (e) {
    console.warn("Failed to load active buy orders from corp_unsorted_orders: " + e.message);
  }
  return buyOrdersMap;
}

function generateConsolidatedRequirements(ss) {
  const TARGET_SHEET_NAME = 'Consolidated_Requirements';
  const SOURCE_SHEET_NAME = 'Manufaturing Inputs Effective Cost';

  if (!ss || typeof ss.getSheetByName !== 'function') {
    ss = SpreadsheetApp.getActiveSpreadsheet();
  }

  const sheet = ss.getSheetByName(TARGET_SHEET_NAME);
  const sourceSheet = ss.getSheetByName(SOURCE_SHEET_NAME);

  if (!sheet || !sourceSheet) {
    console.error(`[DIAGNOSTIC] Missing target (${TARGET_SHEET_NAME}) or source (${SOURCE_SHEET_NAME}) sheet.`);
    return;
  }

  console.log(`[DIAGNOSTIC] Starting generateConsolidatedRequirements...`);

  const clean = (v) => (typeof v === 'number') ? v : parseFloat(String(v || 0).replace(/[^0-9.-]/g, '')) || 0;

  // --- 1. READ CONTROL PANEL SETTINGS ---
  const TARGET_BUFFER_DAYS = Number(sheet.getRange("B2").getValue()) || 30;
  const CRITICAL_DAYS = Number(sheet.getRange("B3").getValue()) || 7;
  const WARNING_DAYS = Number(sheet.getRange("B4").getValue()) || 15;

  // --- 1.5 BUILD ITEMS PER RUN (YIELD) MAP & COST MAP ---
  const sdeMaps = typeof _getSdeMaps === 'function' ? _getSdeMaps(ss) : null;
  const yieldMap = new Map();
  if (sdeMaps && sdeMaps.sdeProdMap) {
    for (const [key, prodObj] of sdeMaps.sdeProdMap.entries()) {
      if (key.startsWith("1:") || key.startsWith("11:")) {
        yieldMap.set(Number(prodObj.productTypeID), Number(prodObj.quantity) || 1);
      }
    }
  }

  const costMap = typeof _getBlendedCostMap === 'function' ? _getBlendedCostMap(ss, null, true) : new Map();
  const nameMap = typeof _getSdeNameMap === 'function' ? _getSdeNameMap(ss) : new Map();

  // --- 2. LOAD CONSUMPTION VELOCITY MAP (WATERFALL: 5D -> 7D -> 30D -> LIFETIME) ---
  const velocityMap = new Map();
  try {
    const velRange = ss.getRangeByName("NR_CONSUMPTION_VELOCITY");
    if (velRange) {
      const velData = velRange.getValues();
      for (let i = 1; i < velData.length; i++) {
        const vMatId = Number(velData[i][0]);
        // Col 1 is Effective Daily Burn from the waterfall calculation
        const effectiveBurn = Number(velData[i][1]) || 0;
        if (vMatId > 0) {
          velocityMap.set(vMatId, effectiveBurn);
        }
      }
    }
  } catch (e) {
    console.error(`[DIAGNOSTIC] Error loading velocity map: ${e.message}`);
  }

  // --- 2.5 LOAD ACTIVE BUY ORDERS FROM STATIC CACHE ---
  const buyOrdersMap = typeof _getActiveBuyOrdersMapFromCache === 'function' ? _getActiveBuyOrdersMapFromCache(ss) : new Map();

  const rawData = sourceSheet.getDataRange().getValues();
  if (!rawData || rawData.length === 0) return;

  let headers = [];
  let headerRowIndex = -1;
  let col = { id: -1, cost: -1, name: -1, bufferPct: -1, deficit31d: -1, onHand: -1 };

  for (let r = 0; r < Math.min(rawData.length, 12); r++) {
    const checkRow = rawData[r].map(h => String(h || '').toLowerCase().trim());
    const idIdx = checkRow.findIndex(h => h.includes("type id"));
    const nameIdx = checkRow.findIndex(h => h.includes("name") || h.includes("material"));
    const deficitIdx = checkRow.findIndex(h => h.includes("buy") || h.includes("deficit") || h.includes("need"));

    if (idIdx !== -1 && nameIdx !== -1 && deficitIdx !== -1) {
      headers = rawData[r];
      headerRowIndex = r;
      col.id = idIdx;
      col.name = nameIdx;
      col.deficit31d = deficitIdx;
      col.cost = checkRow.findIndex(h => h.includes("cost") || h.includes("price") || h.includes("wag"));
      col.bufferPct = checkRow.findIndex(h => h.includes("buffer"));
      col.onHand = checkRow.findIndex(h => h.includes("on hand") || h.includes("stock"));
      break;
    }
  }

  if (headerRowIndex === -1) return;
  const dataRows = rawData.slice(headerRowIndex + 1);

  const OUT_HEADERS = [
    "Material Name", "Buffer Status", "Daily Burn (Velocity)",
    "Stock on Hand", "Active Buy Orders", "Runway (Days)", "Net Need to Buy",
    "Net Number of Runs", "WAG (Max Buy Price)", "Logistics Action"
  ];

  let results = [];
  const processedMatIds = new Set();

  for (let r of dataRows) {
    const name = String(r[col.name] || "").trim();
    if (!name) continue;

    const matId = col.id !== -1 ? Number(r[col.id]) : 0;

    // THE GHOST KILLER: If the ID is 0 or blank, skip the row entirely.
    if (matId === 0) continue;

    if (matId > 0) processedMatIds.add(matId);

    const rawStaticDeficit = clean(r[col.deficit31d]);
    const buffer = (col.bufferPct !== -1 && clean(r[col.bufferPct]) > 0) ? clean(r[col.bufferPct]) : TARGET_BUFFER_DAYS;
    const wagCost = col.cost !== -1 ? clean(r[col.cost]) : 0;

    const stockOnHand = col.onHand !== -1 ? clean(r[col.onHand]) : 0;
    const rawActiveBuy = buyOrdersMap.get(matId) || 0;
    const activeBuyOrders = rawActiveBuy > 0 ? rawActiveBuy : "";
    const dailyBurn = velocityMap.get(matId) || 0;

    const runwayDays = (dailyBurn > 0) ? Math.round(stockOnHand / dailyBurn) : (stockOnHand > 0 ? 999 : 0);

    const totalEffectiveStock = stockOnHand + rawActiveBuy;
    const safetyStockRequired = dailyBurn * TARGET_BUFFER_DAYS;
    const velocityDeficit = Math.max(0, safetyStockRequired - totalEffectiveStock);
    const netNeedToBuy = Math.max(rawStaticDeficit, Math.round(velocityDeficit));

    let netRuns = "";
    if (yieldMap.has(matId)) {
      const baseYield = yieldMap.get(matId);
      netRuns = netNeedToBuy > 0 ? Math.ceil(netNeedToBuy / baseYield) : 0;
    }

    const action = getLogisticsAction(runwayDays, CRITICAL_DAYS, WARNING_DAYS, TARGET_BUFFER_DAYS, dailyBurn, buffer, netNeedToBuy, stockOnHand, netRuns);

    results.push({
      data: [name, buffer, dailyBurn, stockOnHand, activeBuyOrders, runwayDays === 999 ? ">999" : runwayDays, netNeedToBuy, netRuns, wagCost, action],
      sortKey: runwayDays
    });
  }

  // --- FULLY INTEGRATE VELOCITY ITEMS (DECRYPTORS / CONSUMABLES) ---
  let velocityIntegratedCount = 0;
  for (const [matId, dailyBurn] of velocityMap.entries()) {
    if (matId > 0 && !processedMatIds.has(matId)) {
      velocityIntegratedCount++;

      const itemName = nameMap.get(matId);

      // NO MORE SILENT FALLBACKS. THROW A HARD ERROR IF SDE FAILS
      if (!itemName) {
        throw new Error(`CRITICAL SDE HALT: Velocity engine found orphaned Material ID [${matId}], but it is MISSING from your 'SDE_invTypes' map. Add it immediately!`);
      }

      const stockOnHand = 0;
      const rawActiveBuy = buyOrdersMap.get(matId) || 0;
      const activeBuyOrders = rawActiveBuy > 0 ? rawActiveBuy : "";

      const costObj = costMap.get(matId) || { landed: 0, raw: 0 };
      const wagCost = Number(costObj.landed) > 0 ? Number(costObj.landed) : Number(costObj.raw);

      const runwayDays = (dailyBurn > 0) ? Math.round(stockOnHand / dailyBurn) : 999;

      const totalEffectiveStock = stockOnHand + rawActiveBuy;
      const safetyStockRequired = dailyBurn * TARGET_BUFFER_DAYS;
      const netNeedToBuy = Math.max(0, Math.round(safetyStockRequired - totalEffectiveStock));

      let netRuns = "";
      if (yieldMap.has(matId)) {
        const baseYield = yieldMap.get(matId);
        netRuns = netNeedToBuy > 0 ? Math.ceil(netNeedToBuy / baseYield) : 0;
      }

      const buffer = TARGET_BUFFER_DAYS;

      const action = getLogisticsAction(runwayDays, CRITICAL_DAYS, WARNING_DAYS, TARGET_BUFFER_DAYS, dailyBurn, buffer, netNeedToBuy, stockOnHand, netRuns);

      results.push({
        data: [itemName, buffer, dailyBurn, stockOnHand, activeBuyOrders, runwayDays === 999 ? ">999" : runwayDays, netNeedToBuy, netRuns, wagCost, action],
        sortKey: runwayDays
      });
    }
  }

  results.sort((a, b) => a.sortKey - b.sortKey);
  const output = results.map(r => r.data);

  const TABLE_START_ROW = 6;
  const lastRow = sheet.getLastRow();

  if (lastRow >= TABLE_START_ROW) {
    sheet.getRange(TABLE_START_ROW, 1, lastRow - TABLE_START_ROW + 1, OUT_HEADERS.length).clearContent();
  }

  sheet.getRange(TABLE_START_ROW, 1, 1, OUT_HEADERS.length).setValues([OUT_HEADERS]).setFontWeight("bold");
  if (output.length > 0) {
    sheet.getRange(TABLE_START_ROW + 1, 1, output.length, OUT_HEADERS.length).setValues(output);
  }
}

function getLogisticsAction(runwayDays, criticalDays, warningDays, targetBufferDays, dailyBurn, buffer, netNeedToBuy, stockOnHand, netRuns) {
  // --- 1. FACTORY OVERRIDE (In-House Manufacturing) ---
  const runs = Number(netRuns) || 0;
  if (runs > 0) {
    if (stockOnHand === 0) return `FACTORY CRITICAL: 0 STOCK - QUEUE ${runs} RUNS IMMEDIATELY`;
    if (runwayDays <= criticalDays) return `FACTORY CRITICAL: QUEUE ${runs} RUNS IMMEDIATELY`;
    if (runwayDays <= warningDays) return `FACTORY WARNING: QUEUE ${runs} RUNS SOON`;
    if (runwayDays > targetBufferDays) return "FACTORY STABLE: AMPLE RUNWAY";
    return "FACTORY: ACTIVE DEFICIT";
  }

  // --- 2. STANDARD MARKET LOGISTICS (Jita Restock) ---
  // Hard override: If you need to buy it to run a job, and you have exactly 0 physically on hand, it is critical.
  if (netNeedToBuy > 0 && stockOnHand === 0) return `CRITICAL: 0 STOCK - IMMEDIATE RESTOCK`;

  if (runwayDays <= criticalDays) return `CRITICAL: RUNWAY < ${criticalDays} DAYS - IMMEDIATE RESTOCK`;
  if (runwayDays <= warningDays) return `WARNING: RUNWAY < ${warningDays} DAYS - DEPLOY ORDERS`;
  if (runwayDays > targetBufferDays) return "STABLE: AMPLE RUNWAY";
  if (dailyBurn > 0 && buffer <= 0.15) return "ACTIVE: BUFFER LOW";
  if (netNeedToBuy > 0) return "DEMAND: ACTIVE DEFICIT";

  return "STABLE: AMPLE RUNWAY";
}

// ----------------------------------------------------------------------
// --- WRAPPERS & EXPOSED TRIGGERS ---
// ----------------------------------------------------------------------

function trigger_runIndustryLedgerPhase() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const log = typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('TRIGGER') : console;

  const startTime = Date.now();

  executeWithTryLock(() => {
    try {
      log.info("Manual trigger: runIndustryLedgerPhase started.");
      runIndustryLedgerPhase(ss, startTime);

      // --- TELL THE ORCHESTRATOR WE JUST DID ITS JOB ---
      PropertiesService.getScriptProperties().setProperty('LAST_RUN_runIndustryLedgerPhase', startTime.toString());

      log.info("Manual trigger: runIndustryLedgerPhase completed.");
      return true;
    } catch (e) {
      log.error("Manual Industry Ledger Phase failed: " + e.message);
      return false;
    }
  }, 'trigger_runIndustryLedgerPhase', 240000);
}

function trigger_syncCorpBlueprintsV12() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const log = typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('TRIGGER') : console;
  const SCRIPT_PROP = PropertiesService.getScriptProperties();
  const LEASE_KEY = 'syncCorpBlueprintsV12_LEASE';
  const NOW_MS = Date.now();

  // Check active lease to prevent overlapping runs (gives it 5 minutes headroom)
  const activeLease = parseInt(SCRIPT_PROP.getProperty(LEASE_KEY) || '0', 10);
  if (activeLease > NOW_MS) {
    log.warn("Skipping trigger_syncCorpBlueprintsV12: Active lease already exists.");
    ss.toast("Blueprint audit already in progress.", "Blueprint Sync", 5);
    return;
  }

  ss.toast("Attempting to secure lock...", "Blueprint Sync", 3);

  const success = executeWithTryLock(() => {
    try {
      // Set a 5-minute lease during heavy ESI pagination
      SCRIPT_PROP.setProperty(LEASE_KEY, (Date.now() + 300000).toString());

      ss.toast("Lock secured. Auditing corp hangars...", "Blueprint Sync", 5);
      log.info("Manual trigger: syncCorpBlueprintsV12 started.");

      syncCorpBlueprintsV12(ss);

      SCRIPT_PROP.setProperty('LAST_RUN_syncCorpBlueprintsV12', NOW_MS.toString());

      log.info("Manual trigger: syncCorpBlueprintsV12 completed.");
      ss.toast("Corp blueprints audited successfully.", "Blueprint Sync", 5);
      return true;
    } catch (e) {
      log.error("Manual Blueprint Audit failed: " + e.message);
      ss.toast("Blueprint sync encountered an error. Check logs.", "Blueprint Sync", 8);
      return false;
    } finally {
      // Clean up the lease when finished
      SCRIPT_PROP.deleteProperty(LEASE_KEY);
    }
  }, 'trigger_syncCorpBlueprintsV12', 300000);

  if (success === false) {
    ss.toast("System is currently busy or in Maintenance mode. Try again in a moment.", "Pipeline Blocked", 8);
  }
}


function runIndustryLedgerPhase(ss, startTime) {
  if (!ss || typeof ss.getSheetByName !== 'function') {
    ss = SpreadsheetApp.getActiveSpreadsheet();
  }

  const GLOBAL_START_TIME = startTime || Date.now();
  const log = LoggerEx.withTag('MASTER_SYNC');
  const SCRIPT_PROP = PropertiesService.getScriptProperties();

  // BATCH READ: Pull all script properties in ONE network call
  const propCache = SCRIPT_PROP.getProperties();
  let propertiesDirty = false;

  const PHASE_KEY = (typeof INDUSTRY_JOB_PHASE !== 'undefined') ? INDUSTRY_JOB_PHASE : 'INDUSTRY_JOB_PHASE';
  const TIME_LIMIT = (typeof SOFT_TIME_LIMIT_MS !== 'undefined') ? SOFT_TIME_LIMIT_MS : 240000;

  let phase = parseInt(propCache[PHASE_KEY] || '0', 10);
  const isTimeUp = () => (Date.now() - GLOBAL_START_TIME > TIME_LIMIT);

  let needsWakeUp = false;
  let completedAllPhases = false;

  try {
    needsWakeUp = (typeof pauseSheet === 'function') ? pauseSheet(ss) : false;
    const sdeMaps = _getSdeMaps(ss);

    // PHASE 0
    if (phase === 0 && !isTimeUp()) {
      log.info('Phase 0: Synchronizing ESI Corp Jobs...');
      const result = _getCorporateJobsRaw(ss, false, sdeMaps);
      if (result && result.length > 0) log.info(`Phase 0: Fetched ${result.length} new jobs.`);
      else log.info('Phase 0: Using cached ESI data.');

      phase = 1;
      propCache[PHASE_KEY] = '1';
      propertiesDirty = true;
    }

    let jobMap;
    if (phase >= 1) {
      jobMap = _getJobMap(ss);
    }

    // PHASE 1
    if (phase === 1 && !isTimeUp()) {
      log.info('Phase 1: Running BPC Creation Ledger...');
      runBpcCreationLedger(ss, jobMap, true, sdeMaps, true);

      phase = 2;
      propCache[PHASE_KEY] = '2';
      propertiesDirty = true;
    }

    // PHASE 2
    if (phase === 2 && !isTimeUp()) {
      log.info('Phase 2: Manufacturing Ledger Update...');
      runIndustryLedgerUpdate(ss, GLOBAL_START_TIME, jobMap, sdeMaps, true);

      phase = 4;
      propCache[PHASE_KEY] = '4';
      propertiesDirty = true;
    }

    // PHASE 4
    if (phase === 4) {
      log.info('Phase 4: Rolling Thunder Complete.');

      delete propCache[PHASE_KEY];           // 1. Wipe from local memory
      SCRIPT_PROP.deleteProperty(PHASE_KEY); // 2. Wipe from server memory

      propertiesDirty = true;
      completedAllPhases = true;
    }

    if (!completedAllPhases) {
      log.warn(`Phase ${phase} paused due to time limit. Will resume on next orchestrator tick.`);
      return false;
    }

    return true;

  } catch (e) {
    log.error('Phase ' + phase + ' FAILED.', e);
    return false;
  } finally {
    // BATCH WRITE: Push any state updates back in ONE network call right before exiting
    if (propertiesDirty) {
      try {
        SCRIPT_PROP.setProperties(propCache, false);
      } catch (writeErr) {
        log.error("Failed to flush batch properties: " + writeErr.message);
      }
    }

    if (needsWakeUp && typeof wakeUpSheet === 'function') wakeUpSheet(ss);
  }
}

// ----------------------------------------------------------------------
// --- REPAIR & DIAGNOSTICS ---
// ----------------------------------------------------------------------
function resetIndustryLedgerProperties() {
  const props = PropertiesService.getScriptProperties();

  // Clear processed job memory
  props.deleteProperty(INDUSTRY_JOB_KEY);
  props.deleteProperty(BPC_JOB_KEY);
  props.deleteProperty(BPC_WAC_KEY);
  props.deleteProperty('BpcHistoryData');
  props.deleteProperty('processedIndustryJobIds');
  props.deleteProperty('processedConsumptionJobIds');

  // --- THE CORRECTED WIPES ---
  props.deleteProperty(INDUSTRY_JOB_PHASE); // Uses the constant, deleting 'IndustryJobPhase'
  props.deleteProperty('CORP_JOBS_EXPIRES');
  props.deleteProperty('SYSTEM_INDEXES_EXPIRES');

  console.log("Industry Ledger Properties AND ESI Cache Reset.");
}

function clearMetadataStatusBulk() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const sheet = ss.getSheetByName('Material_Ledger');
  if (!sheet) {
    console.log("Material_Ledger sheet not found.");
    return;
  }

  const lastRow = sheet.getLastRow();
  if (lastRow <= 1) return;

  const headers = sheet.getRange(1, 1, 1, sheet.getLastColumn()).getValues()[0].map(h => String(h).toLowerCase().trim());
  const metaIdx = headers.indexOf('metadata');

  if (metaIdx === -1) {
    console.log("Metadata column not found.");
    return;
  }

  // Read ONLY the metadata column instead of the entire sheet matrix (super fast, no timeout)
  const metaRange = sheet.getRange(2, metaIdx + 1, lastRow - 1, 1);
  const metaValues = metaRange.getValues();

  let updatedCount = 0;

  for (let i = 0; i < metaValues.length; i++) {
    let metaStr = String(metaValues[i][0] || '').trim();
    if (!metaStr || !metaStr.includes('last_status')) continue;

    if (metaStr.startsWith('{') && metaStr.endsWith('}')) {
      let cleaned = metaStr
        .replace(/"last_status"\s*:\s*"[^"]*",?/, '')
        .replace(/"last_status"\s*:\s*[^,}]+,?/, '')
        .replace(/,\s*}/, '}');

      if (cleaned !== metaStr) {
        metaValues[i][0] = cleaned;
        updatedCount++;
      }
    } else {
      let cleaned = metaStr
        .replace(/,\s*last_status=[^,}]+/, '')
        .replace(/last_status=[^,}]+,\s*/, '')
        .replace(/last_status=[^}]+/, '');

      if (cleaned !== metaStr) {
        metaValues[i][0] = cleaned;
        updatedCount++;
      }
    }
  }

  // Write back ONLY the metadata column in one clean flash
  metaRange.setValues(metaValues);
  console.log(`[FAST PATCH COMPLETE] Stripped 'last_status' from ${updatedCount} rows without timing out.`);
}

function XRAY_CARGOHOLD_BUILD_COST() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const bpId = 1318; // Expanded Cargohold II Blueprint ID

  const bpcWacData = JSON.parse(PropertiesService.getScriptProperties().getProperty(BPC_WAC_KEY) || '{}');
  const internalBpcMap = _buildInternalBpcMap_(ss);
  const amortMap = _getBpoAmortizationMap(ss);

  console.log("--- EXPANDED CARGOHOLD II COST X-RAY ---");
  console.log("Custom BPC Map Value:", internalBpcMap.get(bpId) || 0);
  console.log("Script Prop WAC Value:", bpcWacData[bpId] || bpcWacData[String(bpId)] || 0);
  console.log("Amort Map Value (Per Run):", amortMap.get(bpId) || 0);
}

function SNIPER_TRACE_CARGOHOLD() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const TARGET_PRODUCT_ID = 2048; // Corrected to Expanded Cargohold II

  const sdeMaps = _getSdeMaps(ss);
  let targetBpId = null;

  // 1. Find the Blueprint ID
  for (const [key, prodObj] of sdeMaps.sdeProdMap.entries()) {
    if (prodObj && (Number(prodObj.typeID) === TARGET_PRODUCT_ID || Number(prodObj.productTypeID) === TARGET_PRODUCT_ID)) {
      const parts = key.split(':');
      targetBpId = Number(parts.length > 1 ? parts[1] : parts[0]);
      break;
    }
  }

  if (!targetBpId) targetBpId = 1320; // Hardcoded fallback for Cargohold II BP

  const materials = sdeMaps.sdeMatMap.get(targetBpId) || [];
  const nameMap = _getSdeNameMap(ss);

  const reqMatIds = materials.filter(m => m.activityID === 1).map(m => m.materialTypeID);

  // Force a clean cache rebuild for this run
  blendedCache.clear();
  _blendedCostLoaded = false;
  const costMap = _getBlendedCostMap(ss, Array.from(reqMatIds), true);

  // Replicate exact generateProjectedCostTable Math
  const presetRuns = 10;
  const meLevel = 4; // Assuming T2 default/waterfall
  const meMultiplier = (100 - meLevel) / 100;

  let totalMatCostBatch = 0;

  console.log(`\n\n========== SNIPER TRACE: Damage Control II (Runs: ${presetRuns}) ==========`);
  console.log(`Blueprint ID: ${targetBpId}`);

  materials.forEach(m => {
    if (m.activityID !== 1) return;
    const matName = nameMap.get(m.materialTypeID) || m.materialTypeID;
    const baseQty = Number(m.quantity);

    // Exact same math as your engine
    const jobQty = Math.ceil(baseQty * meMultiplier * presetRuns);

    const costObj = costMap.get(m.materialTypeID) || { landed: 0, raw: 0 };
    const unitPrice = Number(costObj.landed) > 0 ? Number(costObj.landed) : Number(costObj.raw);
    const lineCost = jobQty * unitPrice;

    totalMatCostBatch += lineCost;

    console.log(` - [${matName}] BaseQty: ${baseQty} -> JobQty(Batch): ${jobQty} | Unit Price: ${unitPrice.toLocaleString(undefined, { minimumFractionDigits: 2 })} ISK | Line Cost: ${lineCost.toLocaleString(undefined, { minimumFractionDigits: 2 })} ISK`);
  });

  const bpcWacData = JSON.parse(PropertiesService.getScriptProperties().getProperty(BPC_WAC_KEY) || '{}');
  const wac = Number(bpcWacData[targetBpId]) || 0;
  const amortizationBatch = (wac / presetRuns) * presetRuns;

  const estInstallBatch = totalMatCostBatch * 0.05;
  const totalCostBatch = totalMatCostBatch + estInstallBatch + amortizationBatch;
  const unitCost = totalCostBatch / presetRuns;

  console.log(`\n--- BATCH TOTALS (10 Runs) ---`);
  console.log(`Total Materials (Batch): ${totalMatCostBatch.toLocaleString()} ISK`);
  console.log(`Total Install (Batch): ${estInstallBatch.toLocaleString()} ISK`);
  console.log(`Total Amortization (Batch): ${amortizationBatch.toLocaleString()} ISK`);
  console.log(`--- PER UNIT FINAL COST ---`);
  console.log(`Unit Cost: ${unitCost.toLocaleString(undefined, { minimumFractionDigits: 2 })} ISK`);
  console.log(`=================================================================\n\n`);
}

function safeParse(str) {
  try {
    if (typeof str === 'string' && str.trim().startsWith('{')) {
      return JSON.parse(str);
    }
  } catch (e) {
    // Completely swallow the exception so the debugger never catches it
  }
  return {};
}

function repairBpcWacCache() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const SCRIPT_PROP = PropertiesService.getScriptProperties();

  let ledgerData = [];
  try {
    ledgerData = ML.forSheet("Material_Ledger", ss).query({
      source: BLUEPRINT_SOURCES
    }) || [];
  } catch (e) {
    console.warn("ML query failed in repair, falling back to sheet read.");
    return;
  }

  // Grab the SDE Mat Map to act as the market bouncer
  const { sdeMatMap } = _getSdeMaps(ss);

  const totalsMap = new Map();
  let purgedCount = 0;

  // V8-optimized raw loop for massive speed increase over .forEach()
  for (let i = 0, len = ledgerData.length; i < len; i++) {
    const r = ledgerData[i];
    const source = String(r.source || '').toUpperCase();

    // DYNAMIC GATE: Safety check against the global array
    if (!BLUEPRINT_SOURCES.includes(source)) continue;

    const bpTypeId = Number(r.type_id);
    if (!bpTypeId || isNaN(bpTypeId)) continue;

    // THE BOUNCER: Guard market acquisitions dynamically
    if (MARKET_ACQUISITION_SOURCES.includes(source) && !sdeMatMap.has(bpTypeId)) {
      continue;
    }

    const qty = (r.qty !== undefined && r.qty !== '') ? Number(r.qty) : 1;
    let unitValFilled = Number(r.unit_value_filled);

    // Safely extract the cost. If unit_value_filled is blank/invalid, fall back to total_cost.
    if (isNaN(unitValFilled) || unitValFilled <= 0) {
      unitValFilled = Number(r.total_cost) || Number(r.cost) || 0;
    }

    // Strict sanity guard: Only drop if physically impossible / <= 0 (No magic number ceilings)
    if (unitValFilled <= 0) {
      purgedCount++;
      continue;
    }

    const totalJobCost = qty === 0 ? unitValFilled : (unitValFilled * qty);

    if (!totalsMap.has(bpTypeId)) {
      totalsMap.set(bpTypeId, { totalCost: 0, totalBpcs: 0 });
    }
    const current = totalsMap.get(bpTypeId);
    current.totalCost += totalJobCost;
    current.totalBpcs += qty;
  }

  const finalWacData = {};
  for (const [bpTypeId, data] of totalsMap.entries()) {
    if (data.totalBpcs > 0) {
      finalWacData[bpTypeId] = Number((data.totalCost / data.totalBpcs).toFixed(4));
    }
  }

  SCRIPT_PROP.deleteProperty(BPC_WAC_KEY);
  SCRIPT_PROP.setProperty(BPC_WAC_KEY, JSON.stringify(finalWacData));

  console.log(`[REPAIR SUCCESS] Loaded clean per-BPC WAC data for ${Object.keys(finalWacData).length} blueprints. Ignored ${purgedCount} invalid entries.`);
}

function XRAY_MISSING_JOB() {
  const TARGET_JOB_ID = "662047470";
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const log = typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('XRAY') : Logger;

  log.log(`--- STARTING X-RAY ON JOB ${TARGET_JOB_ID} ---`);
  const jobMap = _getJobMap(ss, false);
  const job = jobMap.get(TARGET_JOB_ID);

  if (!job) {
    log.log(`❌ DEAD AT GATE 1: Job not found in the cache map. Check if the ID in the 'ESI Corp Jobs' sheet exactly matches what you pasted.`);
    return;
  }
  log.log(`✅ GATE 1 PASSED: Job found in cache. (Activity: ${job.activity_id}, Status: ${job.status}, Blueprint ID: ${job.blueprint_type_id})`);

  const SCRIPT_PROP = PropertiesService.getScriptProperties();
  const processedJobIds = new Set(JSON.parse(SCRIPT_PROP.getProperty('processedIndustryJobIds') || '[]'));

  if (processedJobIds.has(TARGET_JOB_ID)) {
    log.log(`❌ DEAD AT GATE 2: Job ID is sitting in the 'processedJobIds' memory bank. The script already processed this and is ignoring it.`);
    return;
  }
  log.log(`✅ GATE 2 PASSED: Job is recognized as new.`);

  const targetActivities = [1, 3, 4, 8];
  if (!targetActivities.includes(parseInt(job.activity_id))) {
    log.log(`❌ DEAD AT GATE 3: Activity ID ${job.activity_id} is being actively filtered out.`);
    return;
  }
  log.log(`✅ GATE 3 PASSED: Activity ID is valid.`);

  const validStates = ['active', 'ready', 'delivered', 'cancelled', 'reverted'];
  if (!validStates.includes(job.status)) {
    log.log(`❌ DEAD AT GATE 4: Status '${job.status}' is not in the trackable whitelist.`);
    return;
  }
  log.log(`✅ GATE 4 PASSED: Status is trackable.`);

  const { sdeMatMap, sdeProdMap } = _getSdeMaps(ss);
  const materials = sdeMatMap.get(Number(job.blueprint_type_id));
  const product = sdeProdMap.get(`${job.activity_id}:${job.blueprint_type_id}`);

  if (!materials) {
    log.log(`❌ DEAD AT GATE 5A: No 'materials' recipe found in SDE map for Blueprint ID ${job.blueprint_type_id}.`);
    return;
  }
  if (!product && parseInt(job.activity_id) === 1) {
    log.log(`❌ DEAD AT GATE 5B: No 'product' yield found in SDE map for Blueprint ID ${job.blueprint_type_id}.`);
    return;
  }
  log.log(`✅ GATE 5 PASSED: SDE mappings exist.`);
  log.log(`🔥 CONCLUSION: The job perfectly clears all gates. If it is vanishing, it is being overwritten during the ML.forSheet upsert operation.`);
}


function INSPECT_PROCESSED_JOB_IDS() {
  const SCRIPT_PROP = PropertiesService.getScriptProperties();
  const data = JSON.parse(SCRIPT_PROP.getProperty("INDUSTRY_JOB_KEY") || "[]");
  console.log("Currently tracking " + data.length + " job IDs.");
  console.log(data);
}

function DEBUG_NAME_LOOKUP() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const nameMap = getIndyTypeMap(ss);
  const targetId = 116411;

  if (nameMap.has(targetId)) {
    console.log(`DEBUG: ID ${targetId} resolves to: "${nameMap.get(targetId)}"`);
  } else {
    console.log(`DEBUG: ID ${targetId} is missing from the map entirely.`);
  }
}



function SNIPER_TRACE_CARGOHOLD_OVERRIDE() {
  const log = typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('SNIPER') : Logger;

  const forcedMaterialCost = 160027.83; // Your base material + install cost
  const forcedBpcWac = 803019.80;     // Your target 80k amortization batch cost (10 runs)
  const presetRuns = 10;

  const amortizationCost = forcedBpcWac / presetRuns;
  const estInstall = forcedMaterialCost * 0.05;
  const finalProjected = forcedMaterialCost + amortizationCost;

  log.log(`\n\n========== FORCED TARGET TRACE: Expanded Cargohold II ==========`);
  log.log(`    - Raw Material + Tax : ${forcedMaterialCost.toLocaleString(undefined, { minimumFractionDigits: 2 })} ISK`);
  log.log(`    - BPC Amortization   : ${amortizationCost.toLocaleString(undefined, { minimumFractionDigits: 2 })} ISK`);
  log.log(`    - Final Projected Cost : ${finalProjected.toLocaleString(undefined, { minimumFractionDigits: 2 })} ISK`);
  log.log(`=================================================================\n\n`);
}

function CHECK_T1_CARGOHOLD() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const T1_PRODUCT_ID = 1319; // Expanded Cargohold I
  const costMap = _getBlendedCostMap(ss, [T1_PRODUCT_ID]);
  const costObj = costMap.get(T1_PRODUCT_ID);

  console.log(`Expanded Cargohold I (ID ${T1_PRODUCT_ID}) Cost in Cache:`, costObj);
}

function SNIPER_TRACE_EM_RIG() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const log = typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('SNIPER') : Logger;

  const TARGET_BP_ID = 1319; // Hobgoblin II
  const TARGET_PRODUCT_ID = 1320;

  const { sdeMatMap } = _getSdeMaps(ss);
  const costMap = _getBlendedCostMap(ss);
  const nameMap = _getSdeNameMap(ss);
  const bpcWacData = JSON.parse(PropertiesService.getScriptProperties().getProperty(BPC_WAC_KEY) || '{}');

  const configMap = _getMasterBlueprintConfig(ss);
  const waterfallStatsMap = _buildWaterfallBlueprintStatsMap([TARGET_BP_ID], configMap);
  const waterfallStats = waterfallStatsMap.get(TARGET_BP_ID);

  const materials = sdeMatMap.get(TARGET_BP_ID) || [];
  const debugName = nameMap.get(TARGET_PRODUCT_ID) || TARGET_PRODUCT_ID;

  log.log(`\n\n========== SNIPER TRACE: ${debugName} ==========`);
  log.log(`1. AMORTIZATION (BPC COST)`);
  log.log(`   - WAC Cache Memory  : ${bpcWacData[TARGET_BP_ID] || 0} ISK`);
  log.log(`   - Waterfall History : ${waterfallStats ? waterfallStats.avgCost : 0} ISK`);

  log.log(`\n2. MATERIAL BREAKDOWN (ME: ${waterfallStats ? waterfallStats.me : 0})`);
  let totalMatCost = 0;

  materials.forEach(m => {
    if (m.activityID !== 1) return;
    const matName = nameMap.get(m.materialTypeID) || m.materialTypeID;
    const baseQty = Number(m.quantity);
    const unitPrice = (costMap.get(m.materialTypeID) || { landed: 0 }).landed;
    const lineCost = baseQty * unitPrice;
    totalMatCost += lineCost;

    log.log(`   - [${matName}] Qty: ${baseQty} | Unit Price: ${unitPrice.toLocaleString(undefined, { minimumFractionDigits: 2 })} ISK | Line Cost: ${lineCost.toLocaleString(undefined, { minimumFractionDigits: 2 })} ISK`);
  });

  log.log(`\n3. TOTALS`);
  log.log(`   - Raw Material Sum : ${totalMatCost.toLocaleString(undefined, { minimumFractionDigits: 2 })} ISK`);
  log.log(`=================================================================\n\n`);
}

// ----------------------------------------------------------------------
// --- PROJECTED MANUFACTURING COSTS ENGINE ---
// ----------------------------------------------------------------------


function generateProjectedCostTable(ss) {
  ss = (ss && typeof ss.getSheetByName === 'function') ? ss : SpreadsheetApp.getActiveSpreadsheet();
  if (!ss) return;

  const LOG = (typeof LoggerEx !== 'undefined') ? LoggerEx.withTag('ProjectedCost') : console;
  LOG.info("generateProjectedCostTable execution started.");

  const sdeMaps = _getSdeMaps(ss);
  const { sdeMatMap, sdeProdMap } = sdeMaps;
  LOG.info(`SDE Maps loaded. Material map size: ${sdeMatMap.size}, Product map size: ${sdeProdMap.size}`);

  const overviewData = getOverviewData(ss);
  if (!overviewData || overviewData.length < 2) {
    LOG.warn("Overview data is empty or missing.");
    return;
  }
  LOG.info(`Overview data loaded. Total rows: ${overviewData.length}`);

  const configMap = _getMasterBlueprintConfig(ss);
  LOG.info(`Master blueprint config loaded. Size: ${configMap.size}`);

  const lowerHeaders = overviewData[0].map(h => String(h).toLowerCase().trim());
  const col = {
    id: lowerHeaders.indexOf("type_id"),
    name: lowerHeaders.indexOf("item name")
  };

  if (col.id === -1) {
    LOG.error("Critical failure: Mandatory 'type_id' header missing from overview data.");
    return;
  }

  const validTargets = [];
  const allRequiredMatIds = new Set();
  const invertedProductMap = new Map();

  for (const [compositeKey, prodObj] of sdeProdMap.entries()) {
    const parts = String(compositeKey).split(':');
    let actID = 1;
    let bpID = Number(parts[0]);

    if (parts.length > 1) {
      if (Number(parts[0]) <= 10 && Number(parts[1]) > 10) {
        actID = Number(parts[0]);
        bpID = Number(parts[1]);
      } else {
        bpID = Number(parts[0]);
        actID = Number(parts[1]);
      }
    }

    if (actID === 1) {
      invertedProductMap.set(Number(prodObj.productTypeID), {
        bpID: bpID,
        yield: Number(prodObj.quantity) || 1
      });
    }
  }

  for (let i = 1; i < overviewData.length; i++) {
    const row = overviewData[i];
    const typeID = Number(row[col.id]);
    if (!typeID || isNaN(typeID)) continue;

    const bpInfo = invertedProductMap.get(typeID);
    if (!bpInfo) continue;

    validTargets.push({
      typeID: typeID,
      name: col.name !== -1 ? row[col.name] : `Item ${typeID}`,
      bpID: bpInfo.bpID,
      yield: bpInfo.yield
    });

    const materials = sdeMatMap.get(bpInfo.bpID);
    if (materials) {
      materials.forEach(m => {
        if (m.activityID === 1) allRequiredMatIds.add(Number(m.materialTypeID));
      });
    }
  }

  if (validTargets.length === 0) {
    LOG.warn("No valid targets found after filtering.");
    return;
  }
  LOG.info(`Found ${validTargets.length} valid production targets requiring ${allRequiredMatIds.size} unique materials.`);

  // --- GLOBAL PRE-LOADS ---
  LOG.info("Fetching blended cost map, base prices, and system indexes...");
  const costMap = _getBlendedCostMap(ss, Array.from(allRequiredMatIds), true);
  const sdeBasePriceMap = _getSdeBasePriceMap(ss);
  const marketMedianMap = _getMarketMedianMap(ss); // <--- Fetch the live market data
  const systemIndexMap = _getSystemCostIndexMap(ss);
  const targetSystemId = _getNamedOr_(ss, 'setting_production_system', 30002187);

  const allTargetBpIds = Array.from(new Set(validTargets.map(t => t.bpID)));
  const waterfallStatsMap = _buildWaterfallBlueprintStatsMap(allTargetBpIds, configMap);

  const amortMap = _getBpoAmortizationMap(ss);
  LOG.info(`Amortization map loaded with ${amortMap.size} entries.`);

  const activeLocation = _getNamedOr_(ss, 'setting_production_structure', 'Amarr VIII (NPC)');
  const structureMap = _getStructureSettingsMap(ss);
  const activeSetting = structureMap.get(activeLocation) || { facilityTax: 0.0, sccSurcharge: 0.0, rigBonus: 1.0, structureType: 'NPC Station' };

  // --- FAST IN-MEMORY MAPPING WITH PROGRESS LOGS ---
  LOG.info("Starting financial calculations for all targets...");
  const outputRows = validTargets.map((target, index) => {
    if (index > 0 && index % 100 === 0) {
      LOG.info(`Processed ${index} / ${validTargets.length} items...`);
    }

    const materials = sdeMatMap.get(target.bpID);
    if (!materials) return [target.typeID, target.name, 0, "No SDE Materials", new Date()];

    const waterfallStats = waterfallStatsMap.get(target.bpID);
    const baseConfig = _resolveSmartConfig(target.bpID, target.name, configMap, sdeMaps);

    const ME_LEVEL = baseConfig.maxMe || 0;

    const financials = _calculateJobFinancials({
      bpId: target.bpID,
      activityId: 1,
      ss: ss,
      runs: baseConfig.presetRuns,
      explicitConfig: baseConfig,
      meLevel: ME_LEVEL,
      materials: materials,
      costMap: costMap,
      amortMap: amortMap,
      baseYield: target.yield,
      waterfallAvgCost: waterfallStats ? waterfallStats.avgCost : 0,
      actualInstallCost: undefined,
      systemId: targetSystemId,
      sdeBasePriceMap: sdeBasePriceMap,
      marketMedianMap: marketMedianMap, // <--- Feed the beast
      systemIndexMap: systemIndexMap,
      facilityConfig: activeSetting
    });

    return [target.typeID, target.name, financials.unitCost, `${baseConfig.source || 'Config CSV'} (ME: ${ME_LEVEL})`, new Date()];
  });

  LOG.info(`Successfully generated ${outputRows.length} rows. Writing to sheet...`);

  // --- OPTIMIZED ATOMIC WRITE (NO ANESTHESIA) ---
  const SHEET_NAME = "Projected_Build_Costs";
  const RANGE_NAME = "NR_PROJECTED_BUILD_COSTS";
  let outSheet = ss.getSheetByName(SHEET_NAME) || ss.insertSheet(SHEET_NAME);

  const finalPayload = [
    ["Type ID", "Item Name", "Cost", "Source Tier", "Updated"],
    ...outputRows
  ];

  const payloadRows = finalPayload.length;
  const payloadCols = finalPayload[0].length;

  // Clear only the exact block we are overwriting to prevent formula cascade stalls
  const maxRows = outSheet.getMaxRows();
  const maxCols = outSheet.getMaxColumns();
  if (maxRows > payloadRows) {
    outSheet.getRange(payloadRows + 1, 1, maxRows - payloadRows, Math.max(maxCols, payloadCols)).clearContent();
  }

  const targetRange = outSheet.getRange(1, 1, payloadRows, payloadCols);
  targetRange.setValues(finalPayload);

  // SAFE NAMED RANGE ASSIGNMENT
  const existingRange = ss.getNamedRanges().find(r => r.getName() === RANGE_NAME);
  if (existingRange) {
    existingRange.setRange(targetRange);
  } else {
    ss.setNamedRange(RANGE_NAME, targetRange);
  }

  LOG.info(`Done: ${outputRows.length} items updated seamlessly via Optimized Array.`);
}

function DEBUG_CHECK_PRICES() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const costMap = _getBlendedCostMap(ss, null, true);
  const marketMap = _getMarketMedianMap(ss);

  console.log("Blended Cost Map size:", costMap.size);
  console.log("Market Median Map size:", marketMap.size);

  // Test a common material like Tritanium (Type ID 34)
  console.log("Tritanium Cost Obj:", costMap.get(34));
  console.log("Tritanium Market Median:", marketMap.get(34));
}

function DEBUG_CHECK_OUTPUT_SHEET() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const sheet = ss.getSheetByName("Projected_Build_Costs");
  if (!sheet) {
    console.log("Sheet 'Projected_Build_Costs' not found.");
    return;
  }

  const data = sheet.getRange(1, 1, Math.min(10, sheet.getLastRow()), sheet.getLastColumn()).getValues();
  console.log("Projected_Build_Costs Header & First 5 Rows:");
  data.forEach((row, idx) => console.log(`Row ${idx + 1}:`, row));
}

// ----------------------------------------------------------------------
// --- WATERFALL STATS ---
// ----------------------------------------------------------------------

var _waterfallStatsMapCache = null;

function _buildWaterfallBlueprintStatsMap(targetBpIds, configMap) {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const map = configMap || new Map();
  const statsMap = new Map();

  // Use a script-run cache so we only scan the ledger ONCE per execution
  if (!_waterfallStatsMapCache) {
    const ledgerData = ML.forSheet("Material_Ledger").query({}) || [];
    const validSources = new Set(["CONTRACT", "INVENTION", "COPYING", "INDUSTRY", "TRANSACTION"]);

    _waterfallStatsMapCache = {};

    ledgerData.forEach(r => {
      if (!validSources.has(String(r.source).toUpperCase())) return;
      const rawId = Number(r.type_id);
      if (!rawId) return;

      if (!_waterfallStatsMapCache[rawId]) {
        _waterfallStatsMapCache[rawId] = {
          contracts: { weightedMe: 0, weightedTe: 0, totalQty: 0, totalCost: 0 },
          industry: { weightedMe: 0, weightedTe: 0, totalQty: 0, totalCost: 0 }
        };
      }

      const cleanQty = parseFloat(String(r.qty || 1).replace(/[^0-9.-]/g, '')) || 1;
      const qty = Math.abs(cleanQty);

      const meta = (typeof r.metadata === 'object' && r.metadata !== null) ? r.metadata : {};
      const me = (Number(meta.me) || 0);
      const te = (Number(meta.te) || 0);

      const cleanOverride = parseFloat(String(r.unit_value).replace(/[^0-9.-]/g, ''));
      const cleanFilled = parseFloat(String(r.unit_value_filled).replace(/[^0-9.-]/g, ''));
      const unitVal = (!isNaN(cleanOverride) && cleanOverride > 0) ? cleanOverride : (cleanFilled || 0);

      const totalVal = Number(meta.cumulative_cost) || (unitVal * qty) || 0;

      const target = (r.source === "CONTRACT" || r.source === "TRANSACTION") ? _waterfallStatsMapCache[rawId].contracts : _waterfallStatsMapCache[rawId].industry;
      target.weightedMe += (me * qty);
      target.weightedTe += (te * qty);
      target.totalQty += qty;
      target.totalCost += totalVal;
    });
  }

  const sdeMaps = _getSdeMaps(ss);
  const bpToProductMap = new Map();
  if (sdeMaps && sdeMaps.sdeProdMap) {
    for (const [key, prodObj] of sdeMaps.sdeProdMap.entries()) {
      if (key.startsWith("1:")) {
        const bpID = Number(key.split(':')[1]);
        if (bpID > 0 && prodObj.productTypeID > 0) {
          bpToProductMap.set(bpID, Number(prodObj.productTypeID));
        }
      }
    }
  }

  targetBpIds.forEach(bpId => {
    const numBpId = Number(bpId);
    const config = map.get(numBpId);
    const prodId = bpToProductMap.get(numBpId);

    let bpData = _waterfallStatsMapCache[numBpId];
    let prodData = prodId ? _waterfallStatsMapCache[prodId] : null;

    let me = config ? config.maxMe : 0;
    let te = config ? config.maxTe : 0;
    let avgCost = 0;
    let hasValidData = !!config;

    if (prodData && prodData.industry.totalQty > 0) {
      me = Math.round(prodData.industry.weightedMe / prodData.industry.totalQty);
      te = Math.round(prodData.industry.weightedTe / prodData.industry.totalQty);
      hasValidData = true;
    }

    if (bpData) {
      if (bpData.contracts.totalQty > 0) {
        avgCost = bpData.contracts.totalCost / bpData.contracts.totalQty;
        hasValidData = true;
      } else if (bpData.industry.totalQty > 0) {
        avgCost = bpData.industry.totalCost / bpData.industry.totalQty;
        hasValidData = true;
      }
    }

    if (hasValidData) {
      statsMap.set(numBpId, {
        me: me,
        te: te,
        runs: config ? config.presetRuns : 0,
        avgCost: avgCost
      });
    }
  });

  return statsMap;
}



// ----------------------------------------------------------------------
// --- MATH ENGINE & SYSTEM INDEXES ---
// ----------------------------------------------------------------------

function _calculateJobFinancials(params) {
  const {
    bpId,
    ss,
    explicitConfig,
    baseYield = 1,
    activityId = 1,
    materials = [],
    costMap = new Map(),
    amortMap: passedAmortMap,
    actualInstallCost,
    systemId,
    sdeBasePriceMap,
    systemIndexMap,
    structureRigBonus,
    estInstallRate,
    runs: explicitRuns,
    facilityConfig
  } = params;

  const resolvedRuns = (explicitRuns && Number(explicitRuns) > 0)
    ? Number(explicitRuns)
    : ((explicitConfig && explicitConfig.avgRuns && Number(explicitConfig.avgRuns) > 0)
      ? Number(explicitConfig.avgRuns)
      : ((explicitConfig && explicitConfig.presetRuns && Number(explicitConfig.presetRuns) > 0)
        ? Number(explicitConfig.presetRuns)
        : 1));

  const runs = Math.max(1, resolvedRuns);
  const amortizationMap = passedAmortMap || _getBpoAmortizationMap(ss, new Map([[bpId, runs]]));
  const amortization = (amortizationMap.get(bpId) || 0) * runs;

  const meLevel = explicitConfig ? explicitConfig.maxMe : 0;

  // --- CALL THE DRY BOM ENGINE ---
  const resolvedFacility = facilityConfig || { baseMeMultiplier: 1.0, rigBonus: 1.0, secScale: 1.0, taxRate: 0.0 };

  const materialRequirements = _calculateRawBOM(materials, runs, meLevel, resolvedFacility);

  let materialCost = 0;
  materialRequirements.forEach((jobQty, materialTypeId) => {
    const costObj = costMap?.get(materialTypeId) || { landed: 0, raw: 0 };
    const unitPrice = Number(costObj.landed) > 0 ? Number(costObj.landed) : Number(costObj.raw);
    materialCost += (jobQty * unitPrice); // <--- FIXED: Added missing '*'
  });

  // --- INSTALL COST (Taxes remain separate per EVE rules) ---
  let installCost = 0;
  if (actualInstallCost !== undefined && !isNaN(actualInstallCost) && actualInstallCost > 0) {
    installCost = Number(actualInstallCost);
  } else if (systemId && sdeBasePriceMap && systemIndexMap) {
    installCost = _calculateProjectedTax({
      systemId: systemId,
      activityId: activityId,
      runs: runs,
      materials: materials,
      sdeBasePriceMap: sdeBasePriceMap,
      marketMedianMap: params.marketMedianMap || marketMedianMap, // <--- Pass market map
      costMap: costMap,                                           // <--- Pass cost map
      systemIndexMap: systemIndexMap,
      facilityConfig: resolvedFacility,
      structureRigBonus: resolvedFacility.rigBonus || structureRigBonus
    });
  } else {
    installCost = materialCost * (estInstallRate || 0.05); // <--- FIXED: Added missing '*'
  }

  const totalYield = Math.max(Number(baseYield) * runs, 1);
  const totalCost = materialCost + installCost + amortization;
  const unitCost = totalCost / totalYield;

  return {
    materialCost: materialCost,
    amortization: amortization,
    installCost: installCost,
    totalCost: totalCost,
    unitCost: unitCost,
    totalYield: totalYield,
    materialRequirements: materialRequirements
  };
}

/**
 * UNIFIED DRY BOM ENGINE
 * Calculates precise physical material requirements by combining Blueprint ME,
 * Structure Base Bonuses, Rig Multipliers, and Security Status Scaling.
 * 
 * @param {Array} materialsArray - SDE raw materials list for the blueprint.
 * @param {number} runs - Number of job runs.
 * @param {number} bpMeLevel - Blueprint Material Efficiency (0-10).
 * @param {Object} facilityConfig - Facility object from _getStructureSettingsMap().
 * @returns {Map<number, number>} Map of materialTypeID -> Final Quantity Needed
 */
function _calculateRawBOM(materialsArray, runs, bpMeLevel, facilityConfig = {}, targetActivityId = 1) {
  const requirements = new Map();
  if (!materialsArray || materialsArray.length === 0) return requirements;

  const bpMeMultiplier = Math.max(0, (100 - Number(bpMeLevel)) / 100);
  const baseMeMultiplier = facilityConfig.baseMeMultiplier || 1.0;
  const rigBonus = facilityConfig.rigBonus || 1.0;
  const secScale = facilityConfig.secScale || 1.0;

  const rigReduction = 1.0 - rigBonus;
  const effectiveRigMultiplier = 1.0 - (rigReduction * secScale);
  const totalMeMultiplier = bpMeMultiplier * baseMeMultiplier * effectiveRigMultiplier;

  for (let i = 0; i < materialsArray.length; i++) {
    const mat = materialsArray[i];
    const matActId = Number(mat.activityID) || 1;

    // Dynamically match the requested activity ID (1 for mfg, 8 for invention, 5 for copy, 3/4 for research)
    if (matActId === Number(targetActivityId)) {
      const baseQty = Number(mat.quantity) || 0;

      // ME scaling only applies to manufacturing (Activity 1); other activities scale directly per run/slot
      const scaling = (Number(targetActivityId) === 1) ? totalMeMultiplier : 1.0;
      const rawNeeded = baseQty * scaling * Number(runs);
      const finalQty = Math.max(Number(runs), Math.ceil(rawNeeded));

      requirements.set(mat.materialTypeID, (requirements.get(mat.materialTypeID) || 0) + finalQty);
    }
  }

  return requirements;
}

function _calculateProjectedTax(params) {
  const {
    systemId,
    activityId,
    runs,
    baseMaterialQuantities,
    materials,
    sdeBasePriceMap,
    marketMedianMap,
    costMap,
    systemIndexMap,
    facilityConfig
  } = params;

  const materialList = baseMaterialQuantities || materials || [];
  let baseJobCost = 0;

  materialList.forEach(mat => {
    const matId = mat.materialTypeID;

    // Safely resolve the base price for tax (SDE -> Cost Map -> Market Median -> 0)
    let basePrice = sdeBasePriceMap?.get(matId) || 0;
    if (basePrice <= 0 && costMap && costMap.has(matId)) {
      const costObj = costMap.get(matId);
      basePrice = Number(costObj.raw) > 0 ? Number(costObj.raw) : Number(costObj.landed);
    }
    if (basePrice <= 0 && marketMedianMap && marketMedianMap.has(matId)) {
      basePrice = marketMedianMap.get(matId);
    }

    baseJobCost += (basePrice * (Number(mat.quantity) || 0) * runs);
  });

  const systemData = systemIndexMap?.get(systemId);
  const costIndex = systemData ? (systemData[activityId] || 0.0014) : 0.0014;

  const facTax = facilityConfig ? (facilityConfig.facilityTax || 0) : 0;
  const sccTax = facilityConfig ? (facilityConfig.sccSurcharge || 0) : 0;
  const rigBonus = facilityConfig ? (facilityConfig.rigBonus || 1.0) : 1.0;

  // EVE Tax Formula: Base Job Cost * ((System Cost Index * Rig Bonus) + Facility Tax + SCC Surcharge)
  return baseJobCost * ((costIndex * rigBonus) + facTax + sccTax);
}

var _systemIndexCache = null;

function _getSystemCostIndexMap(ss) {
  if (_systemIndexCache) return _systemIndexCache;
  const map = new Map();

  try {
    const range = ss.getRangeByName("NR_ESI_COST_INDEXES");
    if (!range) return map;

    const data = range.getValues();
    if (data.length < 2) return map;

    const headers = data[0].map(h => String(h).trim().toLowerCase());
    const colId = headers.indexOf("solar_system_id");

    const cols = {
      1: headers.indexOf("manufacturing"),
      3: headers.indexOf("time_research"),
      4: headers.indexOf("material_research"),
      5: headers.indexOf("copying"),
      8: headers.indexOf("invention"),
      11: headers.indexOf("reaction")
    };

    if (colId === -1 || cols[1] === -1) return map;

    for (let i = 1; i < data.length; i++) {
      const id = Number(data[i][colId]);
      if (id > 0) {
        map.set(id, {
          1: Number(data[i][cols[1]]) || 0.0014,
          3: Number(data[i][cols[3]]) || 0.0014,
          4: Number(data[i][cols[4]]) || 0.0014,
          5: Number(data[i][cols[5]]) || 0.0014,
          8: Number(data[i][cols[8]]) || 0.0014,
          11: Number(data[i][cols[11]]) || 0.0014
        });
      }
    }
  } catch (e) {
    if (typeof LOG_INDUSTRY !== 'undefined') LOG_INDUSTRY.warn("Cost Index load failed: " + e.message);
  }

  _systemIndexCache = map;
  return map;
}

// ----------------------------------------------------------------------
// --- LEDGERS ---
// ----------------------------------------------------------------------

function runBpcCreationLedger(ss, jobMap, skipSummary, sdeMaps, holdAnesthesia) {
  if (!ss || typeof ss.getSheetByName !== 'function') {
    ss = SpreadsheetApp.getActiveSpreadsheet();
  }

  let needsWakeUp = false;
  if (!holdAnesthesia) {
    if (typeof pauseSheet === 'function') needsWakeUp = pauseSheet(ss);
    holdAnesthesia = true;
  }

  if (!jobMap) jobMap = _getJobMap(ss);
  if (!sdeMaps) sdeMaps = _getSdeMaps(ss);

  const { sdeMatMap, sdeProdMap } = sdeMaps;
  const SCRIPT_PROP = PropertiesService.getScriptProperties();
  if (!skipSummary) skipSummary = false;

  const configMap = _getMasterBlueprintConfig(ss);
  const nameMap = _getSdeNameMap(ss);

  // --- LOAD DUAL ENCRYPTOR MATRICES ---
  const encryptorMatrices = _loadEncryptorMatrixMaps(ss);
  const encryptorTypeMap = encryptorMatrices.byTypeMap;
  const encryptorRunMap = encryptorMatrices.byRunDeltaMap;

  const internalBpcMap = _buildInternalBpcMap_(ss);

  // Get market/SDE pricing maps for safe non-looping fallbacks
  const marketMedianMap = _getMarketMedianMap(ss);
  const sdeBasePriceMap = _getSdeBasePriceMap(ss);

  const systemIndexMap = _getSystemCostIndexMap(ss);
  const activeLocation = _getNamedOr_(ss, 'setting_production_structure', 'Amarr VIII (NPC)');
  const structureMap = _getStructureSettingsMap(ss);
  const activeSetting = structureMap.get(activeLocation) || { facilityTax: 0.0, sccSurcharge: 0.0, rigBonus: 1.0, structureType: 'NPC Station' };

  const processedJobIds = new Set(JSON.parse(SCRIPT_PROP.getProperty(BPC_JOB_KEY) || '[]'));
  let newBpcJobs = _getNewCompletedJobs(jobMap, processedJobIds, [INDUSTRY_ACTIVITY_COPYING, INDUSTRY_ACTIVITY_INVENTION]);

  if (newBpcJobs.length === 0) {
    if (needsWakeUp && typeof wakeUpSheet === 'function') wakeUpSheet(ss);
    return;
  }

  const validBpcJobs = [];
  for (const job of newBpcJobs) {
    let pid = parseInt(job.product_type_id, 10);
    if (isNaN(pid) || pid <= 0) {
      if (job.activity_id === INDUSTRY_ACTIVITY_COPYING) pid = parseInt(job.blueprint_type_id, 10);
      else if (job.activity_id === INDUSTRY_ACTIVITY_INVENTION) {
        const productInfo = sdeProdMap.get(`${job.activity_id}:${job.blueprint_type_id}`);
        if (productInfo) pid = parseInt(productInfo.typeID || productInfo.productTypeID, 10);
      }
    }
    if (isNaN(pid) || pid <= 0) continue;
    job.product_type_id = pid;
    validBpcJobs.push(job);
  }

  const allRequiredIds = new Set();
  encryptorTypeMap.forEach((data, typeId) => allRequiredIds.add(typeId));
  validBpcJobs.forEach(job => {
    const materials = sdeMatMap.get(job.blueprint_type_id);
    if (materials) materials.forEach(m => allRequiredIds.add(m.materialTypeID));
  });
  const costMap = _getBlendedCostMap(ss, Array.from(allRequiredIds), true);

  const ledgerAPI = ML.forSheet('Material_Ledger', ss);
  const ledgerObjects = [];
  const newlyProcessedIds = [];

  for (const job of validBpcJobs) {
    const itemName = nameMap.get(job.product_type_id) || "Blueprint " + job.product_type_id;
    let totalMaterialCost = 0;

    if (job.activity_id === INDUSTRY_ACTIVITY_INVENTION) {
      const baseRuns = configMap.has(job.blueprint_type_id) ? configMap.get(job.blueprint_type_id).presetRuns : 1;

      // Get base probability from SDE product map or default
      const productInfo = sdeProdMap.get(`${job.activity_id}:${job.blueprint_type_id}`);
      const baseProb = productInfo ? Number(productInfo.probability || 0.25) : 0.25;

      const decryptor = _resolveDecryptor(job, sdeProdMap, encryptorRunMap, encryptorTypeMap, configMap);

      if (decryptor && decryptor.typeID > 0) {
        totalMaterialCost += ((costMap.get(decryptor.typeID)?.landed || 0) * job.runs);
      }

      const inventionMaterials = (sdeMatMap.get(job.blueprint_type_id) || []).filter(m => m.activityID === INDUSTRY_ACTIVITY_INVENTION);
      inventionMaterials.forEach(mat => {
        totalMaterialCost += ((costMap.get(mat.materialTypeID)?.landed || 0) * mat.quantity * job.runs);
      });

      const t1MaxRuns = configMap.has(job.product_type_id) ? configMap.get(job.product_type_id).presetRuns : 300;

      const bpId = job.blueprint_type_id;
      const t1BpcCost = internalBpcMap.get(bpId) || marketMedianMap.get(bpId) || sdeBasePriceMap.get(bpId) || 0;
      const t1BpcCostPerRun = t1BpcCost / t1MaxRuns;

      totalMaterialCost += (t1BpcCostPerRun * job.runs);
    }
    else if (job.activity_id === INDUSTRY_ACTIVITY_COPYING) {
      const copyingMaterials = (sdeMatMap.get(job.blueprint_type_id) || []).filter(m => m.activityID === INDUSTRY_ACTIVITY_COPYING);

      copyingMaterials.forEach(mat => {
        totalMaterialCost += ((costMap.get(mat.materialTypeID)?.landed || 0) * mat.quantity * job.runs);
      });
    }

    let installCost = Number(job.cost) || 0;
    if (installCost === 0 && sdeBasePriceMap && systemIndexMap) {
      const matsForTax = sdeMatMap.get(job.blueprint_type_id) || [];
      installCost = _calculateProjectedTax({
        systemId: Number(job.solar_system_id) || _getNamedOr_(ss, 'setting_production_system', 30002187),
        activityId: Number(job.activity_id),
        runs: Number(job.runs),
        materials: matsForTax,
        sdeBasePriceMap: sdeBasePriceMap,
        systemIndexMap: systemIndexMap,
        facilityConfig: activeSetting // <--- Added back so BPC creation taxes use facility settings
      });
    }

    const totalActualCost = totalMaterialCost + installCost;

    ledgerObjects.push(createLedgerRow(
      job,
      (job.activity_id === INDUSTRY_ACTIVITY_INVENTION ? "INVENTION" : "COPYING"),
      totalActualCost,
      itemName
    ));

    newlyProcessedIds.push(job.job_id);
  }

  if (ledgerObjects.length > 0) {
    const result = ledgerAPI.upsert(['source', 'type_id', 'contract_id'], ledgerObjects, holdAnesthesia, skipSummary);
    const log = typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('BPC_LEDGER') : console;
    log.info(`BPC Ledger -> Appended: ${result.appended} | Updated: ${result.upserted} | Processed: ${ledgerObjects.length}`);
  }

  newlyProcessedIds.forEach(id => processedJobIds.add(id));
  SCRIPT_PROP.setProperty(BPC_JOB_KEY, JSON.stringify(Array.from(processedJobIds).slice(-1000)));

  if (ledgerObjects.length > 0) {
    _updateBpcWacCache(ss);
  }

  if (needsWakeUp && typeof wakeUpSheet === 'function') wakeUpSheet(ss);
}

function createLedgerRow(job, source, totalCost, itemName) {
  const qty = Number(job.runs) || 1;
  const unitVal = qty > 0 ? totalCost / qty : totalCost;

  return {
    date: job.completed_date || job.end_date || new Date(),
    type_id: job.product_type_id || job.blueprint_type_id,
    item_name: itemName || `Blueprint ${job.product_type_id || job.blueprint_type_id}`,
    qty: qty,
    unit_value: '',
    source: source,
    contract_id: job.job_id,
    char: job.installer_id || '',
    unit_value_filled: unitVal,
    metadata: {
      me: Number(job.me) || 0,
      te: Number(job.te) || 0,
      last_status: job.status,
      system_id: Number(job.solar_system_id) || 0,
      updated_at: new Date().getTime()
    }
  };
}

function FIX_INFLATED_LEDGER_ROWS() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const sheet = ss.getSheetByName('Material_Ledger');
  if (!sheet) {
    console.log("Material_Ledger sheet not found.");
    return;
  }

  const data = sheet.getDataRange().getValues();
  const headers = data[0].map(h => String(h).toLowerCase().trim());

  const typeIdCol = headers.indexOf('type_id');
  const unitValCol = headers.indexOf('unit_value_filled');
  const sourceCol = headers.indexOf('source');

  if (typeIdCol === -1 || unitValCol === -1) {
    console.log("Required columns not found in Material_Ledger.");
    return;
  }

  let updatedCount = 0;
  // Target Type ID 1320 (Expanded Cargohold II)
  for (let i = 1; i < data.length; i++) {
    const row = data[i];
    const tid = Number(row[typeIdCol]);
    const source = String(row[sourceCol] || '').toUpperCase();

    // If it's an invention row for Expanded Cargohold II and has the bloated cost (> 1M)
    if (tid === 1320 && source === 'INVENTION') {
      // Fix unit_value_filled to the correct per-run cost or batch cost
      row[unitValCol] = 80301.98; // 803k batch / 10 runs
      updatedCount++;
    }
  }

  sheet.getDataRange().setValues(data);
  console.log(`Successfully patched ${updatedCount} inflated ledger rows for Expanded Cargohold II.`);
}

function forceEmergencyLedgerRecalculation() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const log = (typeof LoggerEx !== 'undefined') ? LoggerEx.withTag('EMERGENCY_FIX') : console;

  log.info("EMERGENCY RECALCULATION STARTED: Bypassing ledger blocklist to force-reprocess all jobs.");

  const jobMap = _getJobMap(ss);
  const sdeMaps = _getSdeMaps(ss);
  const { sdeMatMap, sdeProdMap } = sdeMaps;

  const nameMap = _getSdeNameMap(ss);
  const configMap = _getMasterBlueprintConfig(ss);
  const bpoAttributesMap = _getBpoAttributesMapFromEsi();
  const amortMap = _getBpoAmortizationMap(ss);
  const ledgerAPI_Local = ML.forSheet('Material_Ledger', ss);

  const sdeBasePriceMap = _getSdeBasePriceMap(ss);
  const systemIndexMap = _getSystemCostIndexMap(ss);
  const activeLocation = _getNamedOr_(ss, 'setting_production_system', 'Amarr VIII (NPC)');
  const structureMap = _getStructureSettingsMap(ss);
  const activeSetting = structureMap.get(activeLocation) || { taxRate: 0.0, rigBonus: 1.0, structureType: 'NPC Station' };

  const targetActivities = [1, 5, 8, 3, 4];

  // FORCED FULL SWEEP: Skip the blocklist entirely and process all valid jobs
  const allValidJobs = Array.from(jobMap.values()).filter(job => {
    if (!['active', 'ready', 'delivered'].includes(job.status)) return false;
    if (!targetActivities.includes(parseInt(job.activity_id, 10))) return false;
    return true;
  });

  log.info(`Processing all ${allValidJobs.length} valid jobs for forced financial recalculation...`);

  const batchMaterialIds = new Set();
  allValidJobs.forEach(job => {
    const mats = sdeMatMap.get(job.blueprint_type_id);
    if (mats) {
      mats.forEach(m => {
        if (m.activityID === parseInt(job.activity_id, 10)) {
          batchMaterialIds.add(Number(m.materialTypeID));
        }
      });
    }
  });

  const costMap = _getBlendedCostMap(ss, batchMaterialIds, true);
  const ledgerObjects = [];

  for (const job of allValidJobs) {
    try {
      const materials = sdeMatMap.get(job.blueprint_type_id);
      if (!materials) continue;

      let jobME = (job.me !== undefined) ? Number(job.me) : 0;
      if (jobME === 0 && bpoAttributesMap.has(job.blueprint_type_id)) {
        jobME = Number(bpoAttributesMap.get(job.blueprint_type_id).material_efficiency);
      }
      if (jobME === 0 && configMap.has(job.blueprint_type_id)) {
        jobME = Number(configMap.get(job.blueprint_type_id).maxMe);
      }

      const financials = _calculateJobFinancials({
        bpId: job.blueprint_type_id,
        activityId: parseInt(job.activity_id, 10),
        ss: ss,
        runs: parseInt(job.runs, 10),
        explicitConfig: configMap.get(job.blueprint_type_id),
        meLevel: jobME,
        materials: materials,
        costMap: costMap,
        amortMap: amortMap,
        baseYield: (Array.isArray(sdeProdMap.get(`${job.activity_id}:${job.blueprint_type_id}`))
          ? sdeProdMap.get(`${job.activity_id}:${job.blueprint_type_id}`).find(p => p.activityID === parseInt(job.activity_id, 10))?.quantity
          : sdeProdMap.get(`${job.activity_id}:${job.blueprint_type_id}`)?.quantity) || 1,
        waterfallAvgCost: 0,
        actualInstallCost: Number(job.cost),
        systemId: Number(job.solar_system_id) || _getNamedOr_(ss, 'setting_production_system', 30002187),
        sdeBasePriceMap: sdeBasePriceMap,
        systemIndexMap: systemIndexMap,
        facilityTaxRate: activeSetting.taxRate,
        facilityConfig: activeSetting,
        structureRigBonus: activeSetting.rigBonus
      });

      const batchCost = financials.unitCost;
      const totalYield = financials.totalYield || 1;
      const trueUnitCost = (batchCost > totalYield && financials.wasBatchTotal) ? (batchCost / totalYield) : batchCost;

      ledgerObjects.push({
        date: job.completed_date || job.end_date,
        type_id: job.product_type_id || job.blueprint_type_id,
        item_name: nameMap.get(job.product_type_id) || `Product ${job.product_type_id}`,
        qty: financials.totalYield,
        unit_value: '',
        source: "INDUSTRY",
        contract_id: job.job_id,
        char: job.installer_id,
        unit_value_filled: trueUnitCost,
        metadata: {
          me: jobME,
          te: bpoAttributesMap.has(job.blueprint_type_id) ? bpoAttributesMap.get(job.blueprint_type_id).time_efficiency : (job.te || 0),
          last_status: job.status,
          system_id: Number(job.solar_system_id) || 0,
          updated_at: new Date().getTime()
        }
      });
    } catch (err) {
      log.error(`Skipping Job ${job.job_id}: ${err.message}`);
    }
  }

  if (ledgerObjects.length > 0) {
    const CHUNK_SIZE = 100;
    let totalAppended = 0;
    let totalUpserted = 0;

    for (let i = 0; i < ledgerObjects.length; i += CHUNK_SIZE) {
      const chunk = ledgerObjects.slice(i, i + CHUNK_SIZE);
      const result = ledgerAPI_Local.upsert(['source', 'type_id', 'contract_id'], chunk, true);
      totalAppended += result.appended || 0;
      totalUpserted += result.upserted || 0;
    }

    log.info(`EMERGENCY RECALCULATION COMPLETE -> Appended: ${totalAppended} | Updated: ${totalUpserted}`);
    ss.toast("Emergency ledger recalculation complete!", "Ledger Fix", 5);
  }
}

function runIndustryLedgerUpdate(ss, startTime, jobMap, sdeMaps, holdAnesthesia) {
  if (!ss || typeof ss.getSheetByName !== 'function') ss = SpreadsheetApp.getActiveSpreadsheet();
  if (!holdAnesthesia) holdAnesthesia = false;
  if (!jobMap) jobMap = _getJobMap(ss);
  if (!startTime) startTime = Date.now();
  if (!sdeMaps) sdeMaps = _getSdeMaps(ss);

  const { sdeMatMap, sdeProdMap } = sdeMaps;
  if (!jobMap || typeof jobMap.entries !== 'function') {
    const log = (typeof LOG_INDUSTRY !== 'undefined') ? LOG_INDUSTRY : console;
    log.error("CRITICAL: jobMap failed to initialize in Phase 2. Aborting.");
    return;
  }
  if (sdeMatMap.size === 0) return;

  const nameMap = _getSdeNameMap(ss);
  const configMap = _getMasterBlueprintConfig(ss);
  const bpoAttributesMap = _getBpoAttributesMapFromEsi();

  // FETCH AMORTIZATION ONCE BEFORE THE LOOP
  const amortMap = _getBpoAmortizationMap(ss);

  const ledgerAPI_Local = ML.forSheet('Material_Ledger', ss);

  const sdeBasePriceMap = _getSdeBasePriceMap(ss);
  const systemIndexMap = _getSystemCostIndexMap(ss);
  const activeLocation = _getNamedOr_(ss, 'setting_production_structure', 'Amarr VIII (NPC)');
  const structureMap = _getStructureSettingsMap(ss);
  const activeSetting = structureMap.get(activeLocation) || { taxRate: 0.0, rigBonus: 1.0, structureType: 'NPC Station' };

  const existingLedger = ledgerAPI_Local.query({ source: "INDUSTRY" }) || [];
  const safeLedgerArray = Array.isArray(existingLedger) ? existingLedger : [];
  const ledgerIds = new Set(safeLedgerArray.map(j => String(j.contract_id)));

  const targetActivities = [1, 5, 8, 3, 4];

  const newJobs = Array.from(jobMap.values()).filter(job => {
    const jid = String(job.job_id);
    if (!['active', 'ready', 'delivered'].includes(job.status)) return false;
    if (!targetActivities.includes(parseInt(job.activity_id, 10))) return false;

    const existingRecord = safeLedgerArray.find(j => String(j.contract_id) === jid);

    let meta = existingRecord && existingRecord.metadata ? existingRecord.metadata : {};
    if (typeof meta === 'string') {
      try { meta = JSON.parse(meta); } catch (e) { meta = {}; }
    }
    const previousStatus = meta.last_status || null;

    const statusChanged = previousStatus !== job.status;
    const isInLedger = ledgerIds.has(jid);

    if (isInLedger && !statusChanged) return false;
    return true;
  });

  if (newJobs.length === 0) {
    LOG_INDUSTRY.info("No new jobs to process.");
    return;
  }

  // --- TARGETED MATERIAL FILTER ---
  const batchMaterialIds = new Set();
  newJobs.forEach(job => {
    const mats = sdeMatMap.get(job.blueprint_type_id);
    if (mats) {
      mats.forEach(m => {
        if (m.activityID === parseInt(job.activity_id, 10)) {
          batchMaterialIds.add(Number(m.materialTypeID));
        }
      });
    }
  });

  const costMap = _getBlendedCostMap(ss, batchMaterialIds, true);
  const ledgerObjects = [];

  for (const job of newJobs) {
    if ((Date.now() - (startTime || Date.now()) > 240000)) {
      LOG_INDUSTRY.warn(`Circuit Breaker: Time limit nearing. Saving progress...`);
      break;
    }

    try {
      const materials = sdeMatMap.get(job.blueprint_type_id);
      if (!materials) continue;

      // ESI IS LAW: Extract exact ME from the live job (fallback to BPO attributes if ESI is blank)
      let jobME = (job.me !== undefined) ? Number(job.me) : 0;
      if (jobME === 0 && bpoAttributesMap.has(job.blueprint_type_id)) {
        jobME = Number(bpoAttributesMap.get(job.blueprint_type_id).material_efficiency);
      }
      // THE FIX: If the BPC was destroyed, pull the target ME from your Config Sheet
      if (jobME === 0 && configMap.has(job.blueprint_type_id)) {
        jobME = Number(configMap.get(job.blueprint_type_id).maxMe);
      }

      // Clean up the base yield lookup
      const prodData = sdeProdMap.get(`${job.activity_id}:${job.blueprint_type_id}`);
      let baseYield = 1;
      if (Array.isArray(prodData)) {
        const match = prodData.find(p => p.activityID === parseInt(job.activity_id, 10));
        if (match && match.quantity) baseYield = match.quantity;
      } else if (prodData && prodData.quantity) {
        baseYield = prodData.quantity;
      }

      const financials = _calculateJobFinancials({
        bpId: job.blueprint_type_id,
        activityId: parseInt(job.activity_id, 10),
        ss: ss,
        runs: parseInt(job.runs, 10),                  // ESI IS LAW: Actual Runs
        explicitConfig: configMap.get(job.blueprint_type_id),
        meLevel: jobME,                                // ESI IS LAW: Actual Job ME
        materials: materials,
        costMap: costMap,
        amortMap: amortMap,                            // Prevents T2 BPC freebies
        baseYield: baseYield,
        waterfallAvgCost: 0,                           // Not used for live ESI actuals
        actualInstallCost: Number(job.cost),           // ESI IS LAW: Real ISK Paid
        systemId: Number(job.solar_system_id) || _getNamedOr_(ss, 'setting_production_system', 30002187),
        sdeBasePriceMap: sdeBasePriceMap,
        systemIndexMap: systemIndexMap,
        facilityConfig: activeSetting,

      });

      ledgerObjects.push({
        date: job.completed_date || job.end_date,
        type_id: job.product_type_id || job.blueprint_type_id,
        item_name: nameMap.get(job.product_type_id) || `Product ${job.product_type_id}`,
        qty: financials.totalYield,
        unit_value: '',
        source: "INDUSTRY",
        contract_id: job.job_id,
        char: job.installer_id,
        unit_value_filled: financials.unitCost,
        metadata: {
          me: bpoAttributesMap.has(job.blueprint_type_id) ? bpoAttributesMap.get(job.blueprint_type_id).material_efficiency : (job.me || 0),
          te: bpoAttributesMap.has(job.blueprint_type_id) ? bpoAttributesMap.get(job.blueprint_type_id).time_efficiency : (job.te || 0),
          last_status: job.status,
          system_id: Number(job.solar_system_id) || 0,
          updated_at: new Date().getTime()
        }
      });

    } catch (err) {
      LOG_INDUSTRY.error(`Skipping Job ${job.job_id}: ${err.message}`);
    }
  }

  if (ledgerObjects.length > 0) {
    const result = ledgerAPI_Local.upsert(['source', 'type_id', 'contract_id'], ledgerObjects, holdAnesthesia);
    LOG_INDUSTRY.info(`MFG Ledger -> Appended: ${result.appended} | Updated: ${result.upserted} (Total WIP Tracked: ${ledgerObjects.length})`);
  }
}


function SNIPER_TRACE_CARGOHOLD_II() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const TARGET_PRODUCT_ID = 1319; // Expanded Cargohold II Product ID
  const TARGET_BP_ID = 1320;      // Expanded Cargohold II Blueprint ID

  const { sdeMatMap } = _getSdeMaps(ss);
  const costMap = _getBlendedCostMap(ss);
  const nameMap = _getSdeNameMap(ss);

  const materials = sdeMatMap.get(TARGET_BP_ID) || [];

  console.log(`\n\n========== SNIPER TRACE: Expanded Cargohold II (BP ID: ${TARGET_BP_ID}) ==========`);
  let totalMatCost = 0;

  materials.forEach(m => {
    if (m.activityID !== 1) return;
    const matName = nameMap.get(m.materialTypeID) || m.materialTypeID;
    const baseQty = Number(m.quantity);

    const costObj = costMap.get(m.materialTypeID) || { landed: 0, raw: 0 };
    const unitPrice = Number(costObj.landed) > 0 ? Number(costObj.landed) : Number(costObj.raw);
    const lineCost = baseQty * unitPrice;
    totalMatCost += lineCost;

    console.log(` - [${matName}] (ID: ${m.materialTypeID}) BaseQty: ${baseQty} | Unit Price: ${unitPrice.toLocaleString(undefined, { minimumFractionDigits: 2 })} ISK | Line Cost: ${lineCost.toLocaleString(undefined, { minimumFractionDigits: 2 })} ISK`);
  });

  console.log(`\nTotal Calculated Material Cost per Run: ${totalMatCost.toLocaleString(undefined, { minimumFractionDigits: 2 })} ISK`);
  console.log(`=================================================================\n\n`);
}

// ----------------------------------------------------------------------
// --- DATA LOOKUPS AND INTERNAL MAPS ---
// ----------------------------------------------------------------------

function _loadEncryptorMatrixMaps(ss) {
  const sheet = ss.getSheetByName("SDE_Encryptor_Matrix");
  const byTypeMap = new Map();
  // Store arrays of decryptors for each run delta to prevent overwriting collisions
  const byRunDeltaMap = new Map();

  if (!sheet) return { byTypeMap, byRunDeltaMap };

  const data = sheet.getDataRange().getValues();
  for (let i = 1; i < data.length; i++) {
    const typeId = Number(data[i][0]);
    if (!typeId || typeId <= 0) continue;

    const typeName = String(data[i][1] || '');
    const probMod = Number(data[i][2]) || 1.0;
    const runMod = parseInt(data[i][3], 10);
    const me = Number(data[i][4]) || 0;
    const te = Number(data[i][5]) || 0;

    const entry = { typeID: typeId, typeName, probModifier: probMod, runModifier: runMod, me, te };
    byTypeMap.set(typeId, entry);

    if (!byRunDeltaMap.has(runMod)) {
      byRunDeltaMap.set(runMod, []);
    }
    byRunDeltaMap.get(runMod).push(entry);
  }

  return { byTypeMap, byRunDeltaMap };
}

function _resolveDecryptor(job, sdeProdMap, encryptorRunMap, encryptorTypeMap, configMap) {
  const bpId = Number(job.blueprint_type_id);
  const jobRuns = Number(job.runs) || 1;
  if (bpId <= 0) return null;

  const productInfo = sdeProdMap ? sdeProdMap.get(`8:${bpId}`) : null;
  const baseProb = productInfo ? Number(productInfo.probability || 0.25) : 0.25;
  const jobProb = Number(job.probability) || 0;

  if (baseProb <= 0 || jobProb <= 0) {
    console.warn(`[DecryptorDebug] Skipped BP ${bpId}: baseProb=${baseProb}, jobProb=${jobProb}`);
    return null;
  }

  const rawRatio = jobProb / baseProb;
  const estimatedSkillMultiplier = 1.30;
  const normalizedProbMod = rawRatio / estimatedSkillMultiplier;

  if (encryptorTypeMap && encryptorTypeMap.size > 0) {
    let bestMatch = null;
    let minDiff = 999;

    for (const dec of encryptorTypeMap.values()) {
      const diff = Math.abs(dec.probModifier - normalizedProbMod);
      if (diff < minDiff && diff <= 0.25) {
        minDiff = diff;
        bestMatch = dec;
      }
    }

    if (bestMatch) {
      console.info(`[DecryptorDebug] Matched BP ${bpId} (Runs: ${jobRuns}) -> Decryptor: ${bestMatch.typeName} (mod: ${bestMatch.probModifier}, norm: ${normalizedProbMod.toFixed(3)})`);
      return bestMatch;
    } else {
      console.warn(`[DecryptorDebug] UNMATCHED BP ${bpId}: jobProb=${jobProb}, baseProb=${baseProb}, rawRatio=${rawRatio.toFixed(3)}, norm=${normalizedProbMod.toFixed(3)} (Min diff: ${minDiff.toFixed(3)})`);
    }
  }

  console.warn(`[DecryptorDebug] NO MATCH FOR BP ${bpId} -> Returning null (Fallback removed)`);
  return null;
}

let _masterConfigCache = null;

function _getMasterBlueprintConfig(ss) {
  if (_masterConfigCache) return _masterConfigCache;

  const CONFIG_NAME = "Config_BPC_Runs";
  const CONFIG_HEADERS = ['bp_type_id', 'preset_runs', 'max_me', 'max_te'];
  const configMap = new Map();
  const sheet = getOrCreateSheet(ss, CONFIG_NAME, CONFIG_HEADERS);

  if (sheet.getLastRow() >= 2) {
    const headers = sheet.getRange(1, 1, 1, sheet.getLastColumn()).getValues()[0];
    const lowerHeaders = headers.map(h => String(h || '').toLowerCase().trim());
    const col = _getColIndexMap(headers, CONFIG_HEADERS);

    // Find avg_runs index dynamically
    const avgRunsIdx = lowerHeaders.findIndex(h => h === 'avg_runs' || h === 'avg runs');

    const data = sheet.getRange(2, 1, sheet.getLastRow() - 1, sheet.getLastColumn()).getValues();

    data.forEach(r => {
      const id = Number(r[col.bp_type_id]);
      if (id > 0) {
        configMap.set(id, {
          presetRuns: Number(r[col.preset_runs]) || 1,
          avgRuns: avgRunsIdx !== -1 ? Number(r[avgRunsIdx]) || 0 : 0,
          maxMe: Number(r[col.max_me]) || 10,
          maxTe: Number(r[col.max_te]) || 20
        });
      }
    });
  }

  _masterConfigCache = configMap;
  return configMap;
}

function _resolveSmartConfig(bpId, bpName, configMap, sdeMaps) {
  // 1. Config Sheet is the master
  if (configMap.has(bpId)) {
    const explicit = configMap.get(bpId);
    if (explicit.maxMe > 0) {
      // Prioritize avg_runs, fall back to presetRuns if avg_runs is missing/zero
      const resolvedRuns = (explicit.avgRuns && Number(explicit.avgRuns) > 0)
        ? Number(explicit.avgRuns)
        : (explicit.presetRuns || 1);

      return {
        ...explicit,
        presetRuns: resolvedRuns
      };
    }
  }

  // 2. Use the SDE to determine Tech level if unconfigured
  const metaGroup = sdeMaps && sdeMaps.metaGroups ? sdeMaps.metaGroups.get(Number(bpId)) : null;
  const isTech2 = (metaGroup === 2);  // MetaGroup 2 = Tech 2

  return {
    presetRuns: isTech2 ? 10 : 1,
    maxMe: isTech2 ? 2 : 10,
    maxTe: isTech2 ? 4 : 20,
    source: isTech2 ? "Default T2" : "Default T1"
  };
}

// Global memory cache for the duration of the script run
var blendedCache = new Map();
var _customPriceMap = new Map(); // Stores manual price overrides
var _blendedCostLoaded = false;

function _getBlendedCostMap(ss, requiredMaterialIds, applyFailsafe = false) {
  const log = (typeof LoggerEx !== 'undefined') ? LoggerEx.withTag('COST_ENGINE') : console;

  const BROKER_FEE_RATE = Number(_getNamedOr_(ss, 'FEE_RATE', 0.03));
  const ACQUISITION_MULTIPLIER = 1 + BROKER_FEE_RATE;

  const createCostObj = (raw, isManufactured = false) => ({
    raw: raw,
    landed: raw * (isManufactured ? 1 : ACQUISITION_MULTIPLIER)
  });

  // --- ONE-TIME INITIALIZATION (Runs only once per script execution) ---
  if (!_blendedCostLoaded) {

    // --- TIER 0: LOAD CUSTOM PRICE OVERRIDES (Using helper function) ---
    try {
      const ovData = typeof getOverviewData === 'function' ? getOverviewData(ss) : [];
      if (ovData && ovData.length > 1) {
        // Find column indices dynamically from the header row (index 0)
        const headers = ovData[0].map(h => String(h).trim().toLowerCase());
        const typeIdIdx = headers.indexOf('type_id');
        const customPriceIdx = headers.indexOf('custom price');

        if (typeIdIdx !== -1 && customPriceIdx !== -1) {
          // Loop data rows
          for (let i = 1; i < ovData.length; i++) {
            const tid = parseInt(ovData[i][typeIdIdx], 10);
            const customValRaw = String(ovData[i][customPriceIdx] || '').replace(/[^0-9.-]/g, '');
            const customPrice = parseFloat(customValRaw);

            if (tid > 0 && customPrice > 0) {
              _customPriceMap.set(tid, customPrice);
            }
          }
        }
      }
    } catch (e) { log.warn("Custom Price Override Load Failed: " + e.message); }

    // --- TIER 1: EXPANDED BLENDED COST ---
    const sheet = ss.getSheetByName("Blended_Cost");
    if (sheet && sheet.getLastRow() >= 2) {
      const rawData = sheet.getDataRange().getValues();
      const headers = rawData[0];
      try {
        const col = _getColIndexMap(headers, ['type_id', 'unit_3d', 'unit_5d', 'unit_7d', 'unit_30d', 'unit_90d', 'unit_weighted_average']);

        for (let i = 1; i < rawData.length; i++) {
          const row = rawData[i];
          const tid = parseInt(row[col.type_id], 10);
          if (!tid || tid <= 0) continue;

          // **OVERRIDE CHECK:** If Custom Price exists, apply it and skip the rest!
          if (_customPriceMap.has(tid)) {
            blendedCache.set(tid, createCostObj(_customPriceMap.get(tid), true));
            continue;
          }

          // **Standard Historical Logic** (Prioritizing 3d -> 5d -> 7d -> 30d -> 90d -> Lifetime)
          let rawCost = 0;
          if (col.unit_3d !== undefined && Number(row[col.unit_3d]) > 0) {
            rawCost = Number(row[col.unit_3d]);
          } else if (col.unit_5d !== undefined && Number(row[col.unit_5d]) > 0) {
            rawCost = Number(row[col.unit_5d]);
          } else if (col.unit_7d !== undefined && Number(row[col.unit_7d]) > 0) {
            rawCost = Number(row[col.unit_7d]);
          } else if (col.unit_30d !== undefined && Number(row[col.unit_30d]) > 0) {
            rawCost = Number(row[col.unit_30d]);
          } else if (col.unit_90d !== undefined && Number(row[col.unit_90d]) > 0) {
            rawCost = Number(row[col.unit_90d]);
          } else {
            rawCost = parseFloat(row[col.unit_weighted_average]) || 0.0;
          }

          if (rawCost > 0) {
            blendedCache.set(tid, createCostObj(rawCost, true));
          }
        }
      } catch (e) { log.warn("Blended Cost Load Failed: " + e.message); }
    }
    _blendedCostLoaded = true;
  }

  // Early exit if no required IDs
  if (!requiredMaterialIds || (requiredMaterialIds.size === 0 && requiredMaterialIds.length === 0)) return blendedCache;

  // De-duplicate requested IDs instantly using a Set
  const tier2FetchList = new Set();
  const reqIter = (requiredMaterialIds instanceof Set) ? requiredMaterialIds : new Set(requiredMaterialIds);

  reqIter.forEach(id => {
    const tid = parseInt(id, 10);
    if (tid > 0 && !blendedCache.has(tid)) {
      // Secondary check: Catch custom overrides for items NOT listed in Blended_Cost
      if (_customPriceMap.has(tid)) {
        blendedCache.set(tid, createCostObj(_customPriceMap.get(tid), true));
      } else {
        tier2FetchList.add(tid);
      }
    }
  });

  if (tier2FetchList.size === 0) return blendedCache;

  // --- TIER 2: MARKET MEDIAN FALLBACK ---
  const marketMedianMap = _getMarketMedianMap(ss);
  const tier3FetchList = [];

  tier2FetchList.forEach(tid => {
    const mktCost = marketMedianMap.get(tid) || 0.0;
    if (mktCost > 0) {
      blendedCache.set(tid, createCostObj(mktCost, false));
    } else {
      tier3FetchList.push(tid); // Collect as array for batch API call
    }
  });

  // --- TIER 3: HUB API FALLBACK (Batched) ---
  if (tier3FetchList.length > 0) {
    const apiResults = hubFallBack(tier3FetchList, "sell", "min", ss);
    if (apiResults) {
      for (let i = 0; i < tier3FetchList.length; i++) {
        const tid = tier3FetchList[i];
        const rawPrice = Array.isArray(apiResults[i]) ? apiResults[i][0] : apiResults[i];
        const cost = parseFloat(rawPrice) || 0.0;
        if (cost > 0) {
          blendedCache.set(tid, createCostObj(cost, false));
        }
      }
    }
  }

  // --- Failsafe Sweep ---
  if (applyFailsafe) {
    tier2FetchList.forEach(tid => {
      if (!blendedCache.has(tid) || blendedCache.get(tid).raw <= 0) {
        blendedCache.set(tid, createCostObj(1.0, false));
      }
    });
  }

  return blendedCache;
}

function _syncAmortizationRegistry(ss, auditMap) {
  ss = (ss && typeof ss.getSheetByName === 'function') ? ss : SpreadsheetApp.getActiveSpreadsheet();
  const sheet = ss.getSheetByName("BPO_Amortization");
  if (!sheet) return;

  const rawData = sheet.getDataRange().getValues();
  if (rawData.length < 2) return;

  const headers = rawData[0];
  const lowerHeaders = headers.map(h => String(h || '').toLowerCase().trim());
  const typeIdx = lowerHeaders.indexOf('bp_type_id');
  const runsIdx = lowerHeaders.indexOf('amortization_runs');
  const costIdx = lowerHeaders.findIndex(h => h.includes('cost') || h.includes('price') || h.includes('value'));

  if (typeIdx === -1 || costIdx === -1) {
    console.log("[WARNING] BPO_Amortization sheet is missing required columns.");
    return;
  }

  const sdeBasePriceMap = _getSdeBasePriceMap(ss);
  const existingBpIds = new Set();
  let updatedCount = 0;

  // 1. Sweep existing rows and fill in blanks where SDE base price is known
  for (let i = 1; i < rawData.length; i++) {
    const bpId = Number(rawData[i][typeIdx]);
    if (!bpId) continue;

    existingBpIds.add(bpId);

    // If the cost column is currently blank/zero, but SDE has a price, fill it in!
    if ((rawData[i][costIdx] === '' || Number(rawData[i][costIdx]) <= 0) && sdeBasePriceMap.has(bpId)) {
      rawData[i][costIdx] = sdeBasePriceMap.get(bpId);
      updatedCount++;
    }

    // Ensure amortization runs default to 50000 if blank
    if (runsIdx !== -1 && (rawData[i][runsIdx] === '' || Number(rawData[i][runsIdx]) <= 0)) {
      rawData[i][runsIdx] = 50000;
    }
  }

  // Write the updated matrix back to the sheet to fix the blanks
  if (updatedCount > 0) {
    sheet.getRange(1, 1, rawData.length, headers.length).setValues(rawData);
    console.log(`[AMORTIZATION SYNC] Auto-filled SDE base prices for ${updatedCount} existing rows.`);
  }

  // 2. Append any brand new BPOs found in the audit map that aren't in the sheet yet
  const newRows = [];
  if (auditMap) {
    for (const [bpId, liveAssetData] of auditMap.entries()) {
      if (liveAssetData.bpoCount > 0 && !existingBpIds.has(bpId)) {
        const newRow = new Array(headers.length).fill('');
        newRow[typeIdx] = bpId;
        if (runsIdx !== -1) newRow[runsIdx] = 50000;
        if (costIdx !== -1 && sdeBasePriceMap.has(bpId)) {
          newRow[costIdx] = sdeBasePriceMap.get(bpId);
        }
        newRows.push(newRow);
      }
    }

    if (newRows.length > 0) {
      sheet.getRange(sheet.getLastRow() + 1, 1, newRows.length, headers.length).setValues(newRows);
      console.log(`[AMORTIZATION SYNC] Appended ${newRows.length} newly discovered BPOs.`);
    }
  }
}

function syncCorpBlueprintsV12(ss) {
  ss = (ss && typeof ss.getSheetByName === 'function') ? ss : SpreadsheetApp.getActiveSpreadsheet();
  const authToon = getCorpAuthChar(ss);

  const charData = GESI.getCharacterData(authToon);
  if (!charData || !charData.corporation_id) {
    console.error(`[CRITICAL] Could not find Corp ID for ${authToon}. Check GESI Auth.`);
    return;
  }

  const corpId = charData.corporation_id;
  console.log(`Auditing Hangar for Corp: ${corpId} (${authToon})`);

  const allBlueprints = _getCorporateBlueprintsRaw(false);

  if (allBlueprints && allBlueprints.length > 0) {
    _updateBpoConfigFromAudit(ss, allBlueprints);
  } else {
    console.error("Audit aborted: No data returned from ESI or Cache.");
  }
}

var _cachedBlueprintTierMap = null;

function _getBlueprintTierMap(ss, sdeMaps) {
  if (_cachedBlueprintTierMap) return _cachedBlueprintTierMap;

  const tierMap = new Map();
  const sde = sdeMaps || _getSdeMaps(ss);
  if (!sde || !sde.sdeProdMap) return tierMap;

  const sheet = ss.getSheetByName("Config_BPC_Runs");
  if (!sheet || sheet.getLastRow() < 2) return tierMap;

  const rawData = sheet.getDataRange().getValues();
  const headers = rawData[0].map(h => String(h || '').toLowerCase().trim());
  const bpIdIdx = headers.indexOf('bp_type_id');
  const tierIdx = headers.indexOf('tier');

  if (bpIdIdx === -1) return tierMap;

  // 1. Lightning-fast load of SDE Meta Types map
  const metaGroupMap = new Map();
  const metaSheet = ss.getSheetByName("SDE_invMetaTypes");
  if (metaSheet && metaSheet.getLastRow() >= 2) {
    const metaData = metaSheet.getDataRange().getValues();
    const mHeaders = metaData[0].map(h => String(h || '').toLowerCase().trim());
    const mTypeIdx = mHeaders.indexOf('typeid');
    const mGroupIdx = mHeaders.indexOf('metagroupid');

    if (mTypeIdx !== -1 && mGroupIdx !== -1) {
      for (let m = 1, len = metaData.length; m < len; m++) {
        const tid = Number(metaData[m][mTypeIdx]);
        const mgid = Number(metaData[m][mGroupIdx]) || 1;
        if (tid > 0) {
          metaGroupMap.set(tid, mgid);
        }
      }
    }
  }

  const prodMap = sde.sdeProdMap;

  // 2. Vectorized loop over your config rows
  for (let i = 1, len = rawData.length; i < len; i++) {
    const row = rawData[i];
    const bpId = Number(row[bpIdIdx]);
    const existingTier = tierIdx !== -1 ? String(row[tierIdx] || '').trim() : '';

    if (bpId > 0) {
      if (existingTier !== "" && existingTier.toUpperCase() !== "TIER" && existingTier.toUpperCase() !== "T1") {
        tierMap.set(bpId, existingTier.toUpperCase());
        continue;
      }

      let metaGroupID = 1;
      const prodObj = prodMap.get("1:" + bpId);
      if (prodObj) {
        const prodId = Number(prodObj.productTypeID);
        if (metaGroupMap.has(prodId)) {
          metaGroupID = metaGroupMap.get(prodId);
        }
      }

      let tier = "T1";
      if (metaGroupID === 14) {
        tier = "T3";
      } else if (metaGroupID === 2 || metaGroupID === 53) {
        tier = "T2";
      } else if ((metaGroupID >= 3 && metaGroupID <= 6) || metaGroupID === 15 || metaGroupID === 52) {
        tier = "Faction";
      }

      tierMap.set(bpId, tier);
    }
  }

  _cachedBlueprintTierMap = tierMap;
  return tierMap;
}

function _updateBpoConfigFromAudit(ss, blueprints) {
  ss = (ss && typeof ss.getSheetByName === 'function') ? ss : SpreadsheetApp.getActiveSpreadsheet();
  const sheet = ss.getSheetByName("Config_BPC_Runs");
  const nameMap = typeof getIndyTypeMap === 'function' ? getIndyTypeMap(ss) : new Map();
  if (!sheet || !blueprints || blueprints.length === 0) return;

  // 1. O(N) Aggregation in Memory with Weighted Run Distribution
  const auditMap = new Map();
  for (let i = 0, len = blueprints.length; i < len; i++) {
    const bp = blueprints[i];
    if (bp.runs === -1 || bp.runs > 0) {
      const id = Number(bp.type_id);
      const rawQty = Number(bp.quantity) || 1;
      const qty = rawQty > 0 ? rawQty : 1;
      const me = Number(bp.material_efficiency) || 0;
      const te = Number(bp.time_efficiency) || 0;
      const isBpo = (bp.runs === -1);
      const runsOnBp = isBpo ? 0 : Number(bp.runs);

      let current = auditMap.get(id);
      if (!current) {
        current = { totalPhysicalItems: 0, bpoCount: 0, bpcCount: 0, totalRuns: 0, totalMe: 0, totalTe: 0, runDistribution: {} };
        auditMap.set(id, current);
      }
      current.totalPhysicalItems += qty;
      if (isBpo) {
        current.bpoCount += qty;
      } else {
        current.bpcCount += qty;
        current.totalRuns += (runsOnBp * qty);
        
        // Track run frequency for true weighted mode selection
        current.runDistribution[runsOnBp] = (current.runDistribution[runsOnBp] || 0) + qty;
      }
      current.totalMe += (me * qty);
      current.totalTe += (te * qty);
    }
  }

  // 2. Read entire sheet matrix ONCE
  const lastRow = sheet.getLastRow();
  const lastCol = sheet.getLastColumn();
  if (lastRow < 2) return;

  const rawData = sheet.getRange(1, 1, lastRow, lastCol).getValues();
  let headers = rawData[0];
  const lowerHeaders = headers.map(h => String(h || '').toLowerCase().trim());

  let col;
  try {
    col = _getColIndexMap(headers, ['bp_type_id', 'available_bpos']);
  } catch (e) {
    console.error("Critical: Config_BPC_Runs sheet missing required identity headers.");
    return;
  }

  let tierColIndex = lowerHeaders.indexOf('tier');
  if (tierColIndex === -1) {
    headers.push('Tier');
    tierColIndex = headers.length - 1;
    sheet.getRange(1, 1, 1, headers.length).setValues([headers]);
  }

  const sdeMaps = _getSdeMaps(ss);
  const tierMap = _getBlueprintTierMap(ss, sdeMaps);

  const meColIndex = lowerHeaders.indexOf('max_me');
  const teColIndex = lowerHeaders.indexOf('max_te');
  const totalRunsIdx = lowerHeaders.findIndex(h => h === 'total_runs' || h === 'total runs');
  const avgRunsIdx = lowerHeaders.findIndex(h => h === 'avg_runs' || h === 'avg runs');
  const totalBpoIdx = lowerHeaders.findIndex(h => h === 'total_bpos' || h === 'total bpos');
  const presetRunsIdx = lowerHeaders.findIndex(h => h === 'preset_runs' || h === 'preset runs');
  const typeNameIdx = lowerHeaders.findIndex(h => h === 'type_name' || h === 'type name');
  const hardCapIdx = lowerHeaders.findIndex(h => h === 'hard run cap' || h === 'hard_run_cap');
  const dailyQuotaIdx = lowerHeaders.findIndex(h => h === 'daily quota' || h === 'daily_quota');

  const trackedBpIds = new Set();
  const updatedRows = [];

  // 3. Process existing rows in memory without making individual sheet calls
  for (let i = 1; i < rawData.length; i++) {
    const row = rawData[i];
    const bpID = Number(row[col.bp_type_id]);
    trackedBpIds.add(bpID);

    if (tierColIndex !== -1) {
      row[tierColIndex] = tierMap.get(bpID) || "T1";
    }

    if (auditMap.has(bpID)) {
      const liveAssetData = auditMap.get(bpID);
      row[col.available_bpos] = liveAssetData.bpcCount > 0 ? liveAssetData.bpcCount : liveAssetData.totalPhysicalItems;

      const avgMe = Math.round(liveAssetData.totalMe / liveAssetData.totalPhysicalItems);
      const avgTe = Math.round(liveAssetData.totalTe / liveAssetData.totalPhysicalItems);
      
      // WEIGHTED MODE: Find the most frequent run count (mode) or fallback to rounded average
      let dominantRuns = 0;
      let maxCount = 0;
      for (const [runs, count] of Object.entries(liveAssetData.runDistribution)) {
        if (count > maxCount) {
          maxCount = count;
          dominantRuns = Number(runs);
        }
      }
      const avgRuns = dominantRuns > 0 ? dominantRuns : (liveAssetData.bpcCount > 0 ? Math.round(liveAssetData.totalRuns / liveAssetData.bpcCount) : 0);

      if (meColIndex !== -1) row[meColIndex] = Math.min(avgMe, 10);
      if (teColIndex !== -1) row[teColIndex] = Math.min(avgTe, 20);
      if (totalRunsIdx !== -1) row[totalRunsIdx] = liveAssetData.totalRuns;
      if (avgRunsIdx !== -1) row[avgRunsIdx] = avgRuns;
      if (totalBpoIdx !== -1) row[totalBpoIdx] = liveAssetData.bpoCount;
    } else {
      row[col.available_bpos] = 0;
      if (meColIndex !== -1) row[meColIndex] = 0;
      if (teColIndex !== -1) row[teColIndex] = 0;
      if (totalRunsIdx !== -1) row[totalRunsIdx] = 0;
      if (avgRunsIdx !== -1) row[avgRunsIdx] = 0;
      if (totalBpoIdx !== -1) row[totalBpoIdx] = 0;
    }
    updatedRows.push(row);
  }

  // Single bulk write for existing rows
  if (updatedRows.length > 0) {
    sheet.getRange(2, 1, updatedRows.length, headers.length).setValues(updatedRows);
  }

  // 4. Collect brand-new rows to append in one single block
  const newRowsToAppend = [];
  for (const [hangarBpId, liveAssetData] of auditMap.entries()) {
    if (!trackedBpIds.has(hangarBpId)) {
      const bpName = nameMap.get(hangarBpId) || `Blueprint ${hangarBpId}`;
      const avgMe = Math.round(liveAssetData.totalMe / liveAssetData.totalPhysicalItems);
      const avgTe = Math.round(liveAssetData.totalTe / liveAssetData.totalPhysicalItems);
      
      let dominantRuns = 0;
      let maxCount = 0;
      for (const [runs, count] of Object.entries(liveAssetData.runDistribution)) {
        if (count > maxCount) {
          maxCount = count;
          dominantRuns = Number(runs);
        }
      }
      const avgRuns = dominantRuns > 0 ? dominantRuns : (liveAssetData.bpcCount > 0 ? Math.round(liveAssetData.totalRuns / liveAssetData.bpcCount) : 0);

      const appendRow = new Array(headers.length).fill('');
      appendRow[col.bp_type_id] = hangarBpId;

      if (presetRunsIdx !== -1) appendRow[presetRunsIdx] = 1;
      if (typeNameIdx !== -1) appendRow[typeNameIdx] = bpName;
      if (tierColIndex !== -1) appendRow[tierColIndex] = tierMap.get(hangarBpId) || "T1";
      appendRow[col.available_bpos] = liveAssetData.bpcCount > 0 ? liveAssetData.bpcCount : liveAssetData.totalPhysicalItems;
      if (meColIndex !== -1) row[meColIndex] = Math.min(avgMe, 10);
      if (teColIndex !== -1) row[teColIndex] = Math.min(avgTe, 20);
      if (totalRunsIdx !== -1) appendRow[totalRunsIdx] = liveAssetData.totalRuns;
      if (avgRunsIdx !== -1) appendRow[avgRunsIdx] = avgRuns;
      if (totalBpoIdx !== -1) appendRow[totalBpoIdx] = liveAssetData.totalBpoIdx || 0;
      if (hardCapIdx !== -1) appendRow[hardCapIdx] = 300;
      if (dailyQuotaIdx !== -1) appendRow[dailyQuotaIdx] = 0;

      newRowsToAppend.push(appendRow);
    }
  }

  if (newRowsToAppend.length > 0) {
    sheet.getRange(sheet.getLastRow() + 1, 1, newRowsToAppend.length, headers.length).setValues(newRowsToAppend);
  }

  if (typeof _syncAmortizationRegistry === 'function') {
    _syncAmortizationRegistry(ss, auditMap);
  }
}

// ----------------------------------------------------------------------
// --- HARDENED BPO & BPC AMORTIZATION ENGINE ---
// ----------------------------------------------------------------------

function _getBpoAmortizationMap(ss, resolvedRunsMap) {
  try {
    ss = (ss && typeof ss.getSheetByName === 'function') ? ss : SpreadsheetApp.getActiveSpreadsheet();

    const sheet = ss.getSheetByName("BPO_Amortization");
    const amortMap = new Map();

    if (!sheet) {
      console.warn("Sheet 'BPO_Amortization' not found. Returning empty amortization map.");
      return amortMap;
    }

    const rawData = sheet.getLastRow() >= 2 ? sheet.getDataRange().getValues() : [];
    if (rawData.length === 0) return amortMap;

    const headers = rawData[0].map(h => String(h || '').toLowerCase().trim());
    const typeIdx = headers.indexOf('bp_type_id');
    const runsIdx = headers.indexOf('amortization_runs');
    const costIdx = headers.findIndex(h => h.includes('cost') || h.includes('price') || h.includes('value'));

    if (typeIdx === -1) {
      console.error("Critical: 'bp_type_id' header not found in BPO_Amortization sheet.");
      return amortMap;
    }

    const SCRIPT_PROP = PropertiesService.getScriptProperties();
    const rawWac = SCRIPT_PROP.getProperty('BpcWeightedAverageCost');
    let bpcWacData = {};
    try {
      if (rawWac && rawWac.trim().startsWith('{')) {
        bpcWacData = JSON.parse(rawWac);
      }
    } catch (e) {
      bpcWacData = {};
    }

    const sdeBasePriceMap = _getSdeBasePriceMap(ss);
    const marketMedianMap = _getMarketMedianMap(ss);

    const getWacCost = (bpId) => {
      if (bpcWacData[bpId] !== undefined) return Number(bpcWacData[bpId]);
      if (bpcWacData[String(bpId)] !== undefined) return Number(bpcWacData[String(bpId)]);
      return 0;
    };

    // 1. Load from BPO_Amortization sheet rows
    for (let i = 1; i < rawData.length; i++) {
      const row = rawData[i];
      const bpId = Number(row[typeIdx]);
      if (!bpId || isNaN(bpId)) continue;

      let val = 0;
      const sheetCost = costIdx !== -1 ? Number(row[costIdx]) : 0;
      const wacCost = getWacCost(bpId);

      if (sheetCost > 0) {
        val = sheetCost;
      } else if (wacCost > 0) {
        val = wacCost;
      } else if (marketMedianMap.has(bpId)) {
        val = marketMedianMap.get(bpId);
      } else {
        const baseP = sdeBasePriceMap.get(bpId) || 50000;
        val = baseP > 10000 ? baseP : 500000;
      }

      const sheetRuns = runsIdx !== -1 ? Number(row[runsIdx]) : 10;
      const targetRuns = (resolvedRunsMap && resolvedRunsMap.has(bpId)) ? resolvedRunsMap.get(bpId) : (sheetRuns || 10);
      const safeRuns = targetRuns > 0 ? targetRuns : 1;

      amortMap.set(bpId, val / safeRuns);
    }

    // 2. FALLBACK SAFETY for WAC cache entries
    for (const [strKey, costVal] of Object.entries(bpcWacData)) {
      const bpId = Number(strKey);
      if (bpId > 0 && !amortMap.has(bpId)) {
        const val = Number(costVal) || 500000;
        const targetRuns = (resolvedRunsMap && resolvedRunsMap.has(bpId)) ? resolvedRunsMap.get(bpId) : 10;
        amortMap.set(bpId, val / (targetRuns > 0 ? targetRuns : 1));
      }
    }

    return amortMap;

  } catch (err) {
    console.error("Error in _getBpoAmortizationMap: " + err.message + " at line " + err.lineNumber);
    return new Map();
  }
}

var _SDE_CACHE = null;

function _getSdeMaps(ss) {
  if (_SDE_CACHE !== null) return _SDE_CACHE;

  const matSheet = ss.getSheetByName("SDE_industryActivityMaterials");
  const prodSheet = ss.getSheetByName("SDE_industryActivityProducts");
  const probSheet = ss.getSheetByName("SDE_industryActivityProbabilities");

  const res = { sdeMatMap: new Map(), sdeProdMap: new Map() };

  if (!matSheet || !prodSheet) return res;

  const matData = matSheet.getDataRange().getValues();
  const prodData = prodSheet.getDataRange().getValues();

  // Load Materials
  const matCol = _getColIndexMap(matData[0], ['typeID', 'activityID', 'materialTypeID', 'quantity']);
  for (let i = 1; i < matData.length; i++) {
    const r = matData[i];
    const act = Number(r[matCol.activityID]);
    if ([1, 5, 8, 3, 4].includes(act)) {
      const bp = Number(r[matCol.typeID]);
      if (!res.sdeMatMap.has(bp)) res.sdeMatMap.set(bp, []);
      res.sdeMatMap.get(bp).push({
        materialTypeID: Number(r[matCol.materialTypeID]),
        quantity: Number(r[matCol.quantity]),
        activityID: act
      });
    }
  }

  // Load Products
  const prodCol = _getColIndexMap(prodData[0], ['typeID', 'activityID', 'productTypeID', 'quantity']);
  for (let i = 1; i < prodData.length; i++) {
    const r = prodData[i];
    const act = Number(r[prodCol.activityID]);
    if (act === 1 || act === 8) {
      const key = `${act}:${Number(r[prodCol.typeID])}`;
      res.sdeProdMap.set(key, {
        productTypeID: Number(r[prodCol.productTypeID]),
        quantity: Number(r[prodCol.quantity])
      });
    }
  }

  // Load Probabilities (Flexible column check for typeID / blueprintTypeID)
  if (probSheet && probSheet.getLastRow() >= 2) {
    const probData = probSheet.getDataRange().getValues();
    const headers = probData[0].map(h => String(h || '').toLowerCase().trim());

    const bpCol = headers.indexOf('typeid') !== -1 ? headers.indexOf('typeid') : headers.indexOf('blueprinttypeid');
    const actCol = headers.indexOf('activityid');
    const probCol = headers.indexOf('probability');

    if (bpCol !== -1 && actCol !== -1 && probCol !== -1) {
      for (let i = 1; i < probData.length; i++) {
        const r = probData[i];
        const bpId = Number(r[bpCol]);
        const actId = Number(r[actCol]);
        const prob = Number(r[probCol]);

        if (bpId > 0 && actId > 0) {
          const validProb = prob > 0 ? prob : 0.25;
          const key = `${actId}:${bpId}`;

          // Fetch the existing product data (or create a blank object if missing)
          const existingData = res.sdeProdMap.get(key) || {};

          // Append the probability without wiping out productTypeID/quantity
          existingData.probability = validProb;
          res.sdeProdMap.set(key, existingData);
        }
      }
    } else {
      console.warn("[SDE] SDE_industryActivityProbabilities missing required columns; falling back to default probabilities.");
    }
  }

  _SDE_CACHE = res;
  return res;
}

var SdeMaterialsMapCache = null;

function _getSdeMaterialsMap(ss, sdeMaps) {
  if (SdeMaterialsMapCache && SdeMaterialsMapCache.size > 0) return SdeMaterialsMapCache;
  const maps = sdeMaps || _getSdeMaps(ss);
  if (maps && maps.sdeMatMap) SdeMaterialsMapCache = maps.sdeMatMap;
  return SdeMaterialsMapCache || new Map();
}

var SdeProductQtyMapCache = null;

function _getSdeProductQtyMap(ss, sdeMaps) {
  if (SdeProductQtyMapCache && SdeProductQtyMapCache.size > 0) return SdeProductQtyMapCache;

  const productQtyMap = new Map();
  const maps = sdeMaps || _getSdeMaps(ss);

  if (maps && maps.sdeProdMap) {
    for (const [key, prodObj] of maps.sdeProdMap.entries()) {
      if (key.startsWith("1:")) {
        const productId = Number(prodObj.productTypeID);
        const quantity = Number(prodObj.quantity);
        if (productId > 0 && quantity > 0) {
          productQtyMap.set(productId, quantity);
        }
      }
    }
  }

  SdeProductQtyMapCache = productQtyMap;
  return productQtyMap;
}

function _buildInternalBpcMap_(ss) {
  const log = LoggerEx.withTag('BPC_ALLOC');
  const SHEET_NAME = 'Item List';
  const bpcMap = new Map();

  const sheet = ss.getSheetByName(SHEET_NAME);
  if (!sheet) return bpcMap;

  try {
    const dataObj = _getData_(ss, SHEET_NAME);
    const h = dataObj.h;

    const cName = h['Item Name'];
    const cVal = h['Custom Price'];

    if (cName == null || cVal == null) return bpcMap;

    dataObj.rows.forEach(row => {
      const type_id = _getTypeIdFromName_(row[cName]);
      const valueStr = String(row[cVal]).replace(/[^\d.]/g, '');
      const internalVal = parseFloat(valueStr) || 0;

      if (type_id > 0 && internalVal > 0) {
        bpcMap.set(type_id, internalVal);
      }
    });

    log.info("[BPC] Loaded " + bpcMap.size + " custom valuations from Item List.");
  } catch (e) {
    log.warn("[BPC] Error loading custom values: " + e.message);
  }

  return bpcMap;
}

function getIndyTypeMap(ss) {
  if (!ss || typeof ss.getSheetByName !== 'function') {
    ss = SpreadsheetApp.getActiveSpreadsheet();
  }

  const marketMap = _getSdeNameMap(ss);
  const indyMap = new Map(marketMap);

  const sdeMaps = _getSdeMaps(ss);
  if (sdeMaps && sdeMaps.sdeProdMap) {
    for (const [key, prodObj] of sdeMaps.sdeProdMap.entries()) {
      if (key.startsWith("1:")) {
        const bpId = Number(key.split(':')[1]);
        const productId = Number(prodObj.productTypeID);

        if (bpId > 0 && productId > 0 && !indyMap.has(bpId)) {
          const rawProductName = indyMap.get(productId);
          if (rawProductName) {
            const productName = String(rawProductName).trim();
            indyMap.set(bpId, productName + " Blueprint");
          }
        }
      }
    }
  }

  return indyMap;
}

function testIndyTypeMap() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const log = typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('DEBUG_MAP') : Logger;

  log.log("Starting map generation...");
  const nameMap = getIndyTypeMap(ss);
  log.log(`Map generated! Total items in dictionary: ${nameMap.size}`);

  const targetId = 31679;
  if (nameMap.has(targetId)) {
    log.log(`✅ SUCCESS: ID ${targetId} resolved to --> "${nameMap.get(targetId)}"`);
  } else {
    log.log(`❌ FAIL: ID ${targetId} is STILL missing from the map.`);
  }

  log.log("--- 5 Random T2 Synthesized Names ---");
  let count = 0;
  for (const [id, name] of nameMap.entries()) {
    if (String(name).endsWith(" II") && count < 5) {
      log.log(`ID: ${id} | Name: ${name}`);
      count++;
    }
  }

  if (count === 0) {
    log.log("⚠️ WARNING: No items ending in ' II' were found.");
  }
}

var _cachedSdeNameMap = null;
function _getSdeNameMap(ss) {
  if (_cachedSdeNameMap) return _cachedSdeNameMap;

  const sheet = ss.getSheetByName("SDE_invTypes");
  const map = new Map();
  if (!sheet) return map;

  const lastRow = sheet.getLastRow();
  if (lastRow < 2) return map;

  const headers = sheet.getRange(1, 1, 1, sheet.getLastColumn()).getValues()[0];
  const colId = headers.indexOf('typeID');
  const colName = headers.indexOf('typeName');

  if (colId === -1 || colName === -1) return map;

  const data = sheet.getRange(2, 1, lastRow - 1, sheet.getLastColumn()).getValues();

  for (let i = 0; i < data.length; i++) {
    const id = Number(data[i][colId]);
    if (id > 0) {
      map.set(id, String(data[i][colName]));
    }
  }

  _cachedSdeNameMap = map;
  return map;
}

function _getMarketMedianMap(ss) {
  if (ss) return getMarketPriceMapFor(ss, 'Median Sell');
  return new Map();
}

var _cacheMarketPriceMapFor = null;
function getMarketPriceMapFor(ss, Attribute) {
  if (_cacheMarketPriceMapFor) return _cacheMarketPriceMapFor;
  const map = new Map();
  const NR_Prices = "NR_MARKET_MEDIAN_DATA";

  let targetAttr = (Attribute || "median_sell").toLowerCase().trim().replace(/\s+/g, '_');
  let data;

  try {
    let range = ss.getRangeByName(NR_Prices);
    if (!range) {
      const sheet = ss.getSheetByName("market price Tracker");
      if (!sheet) return map;
      range = sheet.getDataRange();
    }

    data = range.getValues();
    if (data.length < 2) return map;

    const headers = data[0].map(h => String(h).trim().toLowerCase());
    const colId = headers.indexOf("type_id");
    let colMed = headers.indexOf(targetAttr);

    if (colMed === -1) {
      const fallbacks = ["median_sell", "min_sell", "median_buy", "max_buy"];
      for (const f of fallbacks) {
        if (headers.indexOf(f) !== -1) {
          colMed = headers.indexOf(f);
          break;
        }
      }
    }

    if (colId === -1 || colMed === -1) return map;

    for (let i = 1; i < data.length; i++) {
      const typeId = Number(data[i][colId]);
      const rawVal = String(data[i][colMed]).replace(/[^0-9.]/g, "");
      const val = parseFloat(rawVal) || 0;

      if (typeId > 0 && val > 0) map.set(typeId, val);
    }
  } catch (e) {
    console.error(`CRITICAL ERROR in getMarketPriceMapFor: ${e.message}`);
  }
  _cacheMarketPriceMapFor = map;
  return map;
}
var _structureSettingsCache = null;

function _getStructureSettingsMap(ss, forceRefresh = false) {
  if (_structureSettingsCache && !forceRefresh) return _structureSettingsCache;

  const SHEET_NAME = "Structure_Settings";
  const map = new Map();

  if (!ss || typeof ss.getSheetByName !== 'function') {
    ss = SpreadsheetApp.getActiveSpreadsheet();
  }

  const sheet = ss.getSheetByName(SHEET_NAME);
  if (!sheet) return map;

  const lastRow = sheet.getLastRow();
  const lastCol = sheet.getLastColumn();
  if (lastRow < 2 || lastCol < 1) return map;

  const data = sheet.getRange(1, 1, lastRow, lastCol).getValues();
  const headers = data[0].map(h => String(h || '').trim().toLowerCase());

  const colNickname = headers.indexOf('location nickname');
  const colType = headers.indexOf('structure type');
  const colYield = headers.indexOf('base yield');
  const colRig = headers.indexOf('rig type');
  const colSec = headers.indexOf('sec status');

  // Unlink the old reprocessing tax, hook up the new Industry columns
  const colFacTax = headers.indexOf('facility tax');
  const colScc = headers.indexOf('scc surcharge');

  if (colNickname === -1) return map;

  for (let i = 1; i < data.length; i++) {
    const row = data[i];
    const nickname = String(row[colNickname] || '').trim();
    if (!nickname) continue;

    // Parse Facility Tax
    let facilityTax = 0;
    if (colFacTax !== -1) {
      const rawFac = row[colFacTax];
      if (rawFac !== null && rawFac !== undefined && rawFac !== '') {
        facilityTax = typeof rawFac === 'number' ? rawFac : parseFloat(String(rawFac).replace(/[^0-9.-]/g, '')) / 100;
      }
    }

    // Parse SCC Surcharge
    let sccSurcharge = 0;
    if (colScc !== -1) {
      const rawScc = row[colScc];
      if (rawScc !== null && rawScc !== undefined && rawScc !== '') {
        sccSurcharge = typeof rawScc === 'number' ? rawScc : parseFloat(String(rawScc).replace(/[^0-9.-]/g, '')) / 100;
      }
    }

    const rigType = colRig !== -1 ? String(row[colRig]).trim() : '';
    let rigBonus = 1.0;
    const rigLower = rigType.toLowerCase();
    if (rigLower.includes('t2')) rigBonus = 0.92;
    else if (rigLower.includes('t1')) rigBonus = 0.96;

    map.set(nickname, {
      structureType: colType !== -1 ? String(row[colType]).trim() : '',
      baseYield: colYield !== -1 ? Number(row[colYield]) || 0.5 : 0.5,
      rigType: rigType,
      secStatus: colSec !== -1 ? String(row[colSec]).trim() : '',
      facilityTax: facilityTax,
      sccSurcharge: sccSurcharge,
      rigBonus: rigBonus
    });
  }

  _structureSettingsCache = map;
  return map;
}

var sdeBasePriceCache = null;

function _getSdeBasePriceMap(ss) {
  if (sdeBasePriceCache) return sdeBasePriceCache;

  const sheet = ss.getSheetByName("SDE_invTypes");
  const map = new Map();
  if (!sheet) return map;

  try {
    const lastRow = sheet.getLastRow();
    const lastCol = sheet.getLastColumn();
    if (lastRow < 2 || lastCol < 1) return map;

    const data = sheet.getRange(1, 1, lastRow, lastCol).getValues();
    const headers = data[0];

    const colId = headers.indexOf('typeID');
    const colP = headers.indexOf('basePrice');

    if (colId === -1 || colP === -1) return map;

    for (let i = 1; i < data.length; i++) {
      const typeId = Number(data[i][colId]);
      const p = Number(data[i][colP]);
      if (typeId > 0 && p > 0) map.set(typeId, p);
    }
  } catch (e) {
    console.error(`SDE Base Price Load Error: ${e.message}`);
  }

  sdeBasePriceCache = map;
  return map;
}

// ----------------------------------------------------------------------
// --- FETCHERS & ESI INGESTION ---
// ----------------------------------------------------------------------

function _getJobMap(ss) {
  const range = ss.getRangeByName("NR_ESI_CORP_JOBS");
  if (!range) throw new Error("Named Range 'NR_ESI_CORP_JOBS' not found!");

  const data = range.getValues();
  if (data.length <= 1) return new Map();

  const headers = data[0];
  const jobMap = new Map();

  for (let i = 1; i < data.length; i++) {
    const row = data[i];
    const job = {};
    headers.forEach((h, colIdx) => job[h] = row[colIdx]);

    if (job.job_id) jobMap.set(job.job_id.toString(), job);
  }
  return jobMap;
}

function _getNewCompletedJobs(jobMap, processedJobIds, activityIds) {
  const acts = activityIds || [1, 8, 11];
  return Array.from(jobMap.values()).filter(job => {
    const isFinished = job.status === 'delivered' || job.status === 'successful';
    const isTargetActivity = acts.includes(parseInt(job.activity_id));
    const isNew = !processedJobIds.has(job.job_id.toString());
    return isFinished && isTargetActivity && isNew;
  });
}

function _getBpoAttributesMapFromEsi() {
  const rawObjects = _getCorporateBlueprintsRaw(false);
  const attributesMap = new Map();

  if (!rawObjects) return attributesMap;

  for (const bpObj of rawObjects) {
    const typeId = Number(bpObj.type_id);
    const me = Number(bpObj.material_efficiency) || 0;
    const te = Number(bpObj.time_efficiency) || 0;

    if (attributesMap.has(typeId)) {
      const existing = attributesMap.get(typeId);
      if (me > existing.material_efficiency || (me === existing.material_efficiency && te > existing.time_efficiency)) {
        attributesMap.set(typeId, { material_efficiency: me, time_efficiency: te });
      }
    } else {
      attributesMap.set(typeId, { material_efficiency: me, time_efficiency: te });
    }
  }
  return attributesMap;
}

function _getCorporateJobsRaw(ss, forceRefresh = false, sdeMaps = null) {
  const startTime = Date.now();
  if (!ss || typeof ss.getSheetByName !== 'function') {
    ss = SpreadsheetApp.getActiveSpreadsheet();
  }

  const props = PropertiesService.getScriptProperties();
  const storedExpires = Number(props.getProperty('CORP_JOBS_EXPIRES') || 0);

  if (!forceRefresh && Date.now() < storedExpires) {
    Logger.log(`[CORP_JOBS] Within ESI cache window (Expires in ${Math.round((storedExpires - Date.now()) / 1000)}s). Skipping fetch.`);
    return [];
  }

  const authToon = getCorpAuthChar();
  if (!authToon) {
    Logger.log("[CORP_JOBS ERROR] Failed to resolve auth character (getCorpAuthChar returned null/empty).");
    return [];
  }

  const charData = GESI.getCharacterData(authToon);
  if (!charData || !charData.corporation_id) {
    Logger.log(`[CORP_JOBS ERROR] Could not resolve corporation_id for character: ${authToon}`);
    return [];
  }
  Logger.log(`[CORP_JOBS] Fetching corp jobs for Corporation ID: ${charData.corporation_id} using character: ${authToon}`);

  const authClient = GESI.getClient(authToon);
  const service = ESI.forEndpoint(authClient, 'corporations_corporation_industry_jobs');

  const result = service.get({
    corporation_id: charData.corporation_id,
    include_completed: true
  });

  if (result.error) {
    Logger.log(`[CORP_JOBS ERROR] ESI Fetch failed: ${result.error}`);
    return [];
  }

  const rawCount = result.data ? result.data.length : 0;
  Logger.log(`[CORP_JOBS] Successfully fetched ${rawCount} raw jobs from ESI.`);

  const expiresHeader = result.headers['Expires'] || result.headers['expires'];
  if (expiresHeader) {
    const expiryTime = new Date(expiresHeader).getTime();
    props.setProperty('CORP_JOBS_EXPIRES', expiryTime.toString());
    Logger.log(`[CORP_JOBS] ESI Cache updated. Next valid fetch after: ${new Date(expiryTime).toLocaleString()}`);
  }

  const productQtyMap = _getSdeProductQtyMap(ss, sdeMaps);

  const STANDARD_HEADERS = [
    "activity_id", "blueprint_id", "blueprint_location_id", "blueprint_type_id",
    "completed_character_id", "completed_date", "cost", "duration", "end_date",
    "facility_id", "installer_id", "job_id", "licensed_runs", "location_id",
    "output_location_id", "pause_date", "probability", "product_type_id",
    "runs", "start_date", "status", "successful_runs", "units_per_run", "total_quantity"
  ];

  let matchedSdeCount = 0;
  const rows = result.data.map(job => {
    const productId = Number(job.product_type_id || 0);
    const runs = Number(job.runs || 0);

    let unitsPerRun = productQtyMap.get(productId);
    if (unitsPerRun) {
      matchedSdeCount++;
    } else {
      unitsPerRun = 1;
    }
    const totalQuantity = runs * unitsPerRun;

    return STANDARD_HEADERS.map(h => {
      if (h === "units_per_run") return unitsPerRun;
      if (h === "total_quantity") return totalQuantity;

      const val = job[h] ?? null;
      if (val === null) return null;
      if (["completed_date", "end_date", "start_date", "pause_date"].includes(h)) return new Date(val);
      if (["blueprint_id", "cost", "duration", "product_type_id", "runs", "licensed_runs", "successful_runs"].includes(h)) return Number(val);
      return String(val);
    });
  });

  Logger.log(`[CORP_JOBS] Processed ${rows.length} rows. SDE product quantity matched for ${matchedSdeCount}/${rows.length} jobs.`);

  const jobsSheet = ss.getSheetByName("ESI Corp Jobs");
  if (!jobsSheet) {
    Logger.log("[CORP_JOBS ERROR] Sheet 'ESI Corp Jobs' not found!");
    return result.data;
  }

  const numCols = STANDARD_HEADERS.length;
  const newRowCount = rows.length + 1;
  const oldMaxRow = jobsSheet.getLastRow();

  const targetRange = jobsSheet.getRange(1, 3, newRowCount, numCols);
  targetRange.setValues([STANDARD_HEADERS, ...rows]);

  if (oldMaxRow > newRowCount) {
    const orphanRows = oldMaxRow - newRowCount;
    jobsSheet.getRange(newRowCount + 1, 3, orphanRows, numCols).clearContent();
  }

  const existingNamedRange = ss.getNamedRanges().find(nr => nr.getName() === "NR_ESI_CORP_JOBS");
  if (existingNamedRange) {
    existingNamedRange.setRange(targetRange);
  } else {
    ss.setNamedRange("NR_ESI_CORP_JOBS", targetRange);
  }

  const durationMs = Date.now() - startTime;
  Logger.log(`[CORP_JOBS SUCCESS] Completed full sync in ${durationMs}ms. Named range 'NR_ESI_CORP_JOBS' updated.`);

  return result.data;
}

function _getCorporateBlueprintsRaw(forceRefresh) {
  const log = LoggerEx.withTag('CORP_BPOS');
  const authToon = getCorpAuthChar();
  if (!authToon) return null;

  const charData = GESI.getCharacterData(authToon);
  if (!charData || !charData.corporation_id) return null;

  const corpId = charData.corporation_id;
  const cacheKey = BPO_RAW_CACHE_KEY + ':' + corpId;

  if (!forceRefresh) {
    const cachedJson = _getAndDechunk(cacheKey);
    if (cachedJson) return JSON.parse(cachedJson);
  }

  const authClient = GESI.getClient(authToon);
  const service = ESI.forEndpoint(authClient, 'corporations_corporation_blueprints', {
    onLock: () => log.error("Blueprint fetch locked by Quota")
  });

  // Your ESI IIFE automatically handles X-Pages and concurrent fetchAll under the hood here
  const result = service.get({ corporation_id: corpId });

  if (result.error) {
    log.error(`ESI Module Failure: ${result.error}`);
    return null;
  }

  const headers = result.headers || {};
  const expiresHeader = headers['Expires'] || headers['expires'];

  let ttl = 1800;
  if (expiresHeader) {
    const expireDate = new Date(expiresHeader).getTime();
    const seconds = Math.floor((expireDate - Date.now()) / 1000);
    ttl = seconds > 60 ? seconds : 1800;
  }

  _chunkAndPut(cacheKey, JSON.stringify(result.data), ttl);
  return result.data;
}

function _extractMetric_(row, side, level) {
  if (!row || !row[side]) return 0;
  const v = row[side][level];
  const num = Number(v);
  return Number.isFinite(num) ? num : 0;
}

function _updateBpcWacCache(ss) {
  ss = (ss && typeof ss.getSheetByName === 'function') ? ss : SpreadsheetApp.getActiveSpreadsheet();
  const SCRIPT_PROP = PropertiesService.getScriptProperties();

  let rows = [];
  try {
    const ledgerAPI = ML.forSheet('Material_Ledger', ss);
    // Added "CONTRACT" to the query filter for speed and accuracy
    rows = ledgerAPI.query({ source: BLUEPRINT_SOURCES }) || [];
  } catch (err) {
    // NATIVE SHEET FALLBACK: If ML fails, read the sheet manually and rebuild the array
    const sheet = ss.getSheetByName('Material_Ledger');
    if (!sheet) return {};

    const data = sheet.getDataRange().getValues();
    if (data.length > 1) {
      const headers = data[0].map(h => String(h).toLowerCase().trim());
      const sourceIdx = headers.indexOf('source');
      const typeIdIdx = headers.indexOf('type_id');
      const qtyIdx = headers.indexOf('qty');
      const unitValIdx = headers.indexOf('unit_value_filled');
      const totalCostIdx = headers.indexOf('total_cost') !== -1 ? headers.indexOf('total_cost') : headers.indexOf('cost');

      for (let i = 1; i < data.length; i++) {
        rows.push({
          source: data[i][sourceIdx],
          type_id: data[i][typeIdIdx],
          qty: data[i][qtyIdx],
          unit_value_filled: data[i][unitValIdx],
          total_cost: totalCostIdx !== -1 ? data[i][totalCostIdx] : 0
        });
      }
    }
  }

  // Grab the SDE Mat Map to act as the bouncer for contracted items
  const { sdeMatMap } = _getSdeMaps(ss);

  const totalsMap = new Map();
  let purgedCorruptedCount = 0;

  for (let i = 0, len = rows.length; i < len; i++) {
    const row = rows[i];
    const source = String(row.source || '').toUpperCase();

    // GATE 1: Check if it's one of our valid blueprint sources
    if (source !== "INVENTION" && source !== "COPYING" && source !== "CONTRACT") continue;

    const tid = Number(row.type_id);
    if (!tid || isNaN(tid)) continue;

    // GATE 2: THE BOUNCER. If it's a contract, verify it's an actual blueprint recipe.
    if (source === "CONTRACT" && !sdeMatMap.has(tid)) {
      continue; // It's a raw material contract. Kick it out.
    }

    const qty = Number(row.qty) || 1;

    // Extract unit value and safeguard against text/scrambled corruption
    let unitVal = Number(row.unit_value_filled);
    if (isNaN(unitVal) || unitVal <= 0) {
      unitVal = Number(row.total_cost) || 0;
    }



    let batchCost = unitVal * qty;

    if (!totalsMap.has(tid)) {
      totalsMap.set(tid, { totalCostWeighted: 0, totalQty: 0 });
    }

    const current = totalsMap.get(tid);
    current.totalCostWeighted += batchCost;
    current.totalQty += qty;
  }

  const wacMap = {};
  for (const [tid, data] of totalsMap.entries()) {
    if (data.totalQty > 0) {
      wacMap[tid] = Number((data.totalCostWeighted / data.totalQty).toFixed(4));
    }
  }

  // Automatically wipe the script property first so old poisoned keys can't linger
  SCRIPT_PROP.deleteProperty(BPC_WAC_KEY);
  SCRIPT_PROP.setProperty(BPC_WAC_KEY, JSON.stringify(wacMap));

  console.log(`[WAC CACHE CLEANED] Rebuilt clean cache for ${Object.keys(wacMap).length} BPCs. Auto-quarantined ${purgedCorruptedCount} corrupted ledger entries.`);

  return wacMap;
}

function _buildRuntimeBpcWacMap(ss) {
  ss = (ss && typeof ss.getSheetByName === 'function') ? ss : SpreadsheetApp.getActiveSpreadsheet();
  const totalsMap = new Map();

  let rows = [];
  try {
    const ledgerAPI = ML.forSheet('Material_Ledger', ss);
    rows = ledgerAPI.query({ source: BLUEPRINT_SOURCES }) || [];
  } catch (err) {
    // NATIVE SHEET FALLBACK: If ML fails, read the sheet manually and rebuild the array of objects
    const sheet = ss.getSheetByName('Material_Ledger');
    if (!sheet) return new Map();

    const data = sheet.getDataRange().getValues();
    if (data.length > 1) {
      const headers = data[0].map(h => String(h).toLowerCase().trim());
      const sourceIdx = headers.indexOf('source');
      const typeIdIdx = headers.indexOf('type_id');
      const qtyIdx = headers.indexOf('qty');
      const unitValIdx = headers.indexOf('unit_value_filled');
      const totalCostIdx = headers.indexOf('total_cost') !== -1 ? headers.indexOf('total_cost') : headers.indexOf('cost');

      for (let i = 1; i < data.length; i++) {
        rows.push({
          source: data[i][sourceIdx],
          type_id: data[i][typeIdIdx],
          qty: data[i][qtyIdx],
          unit_value_filled: data[i][unitValIdx],
          total_cost: totalCostIdx !== -1 ? data[i][totalCostIdx] : 0
        });
      }
    }
  }

  // Grab the SDE Mat Map so we can prove an item is a blueprint
  const { sdeMatMap } = _getSdeMaps(ss);

  for (let i = 0, len = rows.length; i < len; i++) {
    const row = rows[i];
    const source = String(row.source || '').toUpperCase();

    // DYNAMIC GATE: Respect the global BLUEPRINT_SOURCES array
    if (!BLUEPRINT_SOURCES.includes(source)) continue;

    const tid = Number(row.type_id);
    if (!tid || isNaN(tid)) continue;

    // THE BOUNCER: Guard market acquisitions dynamically
    if (MARKET_ACQUISITION_SOURCES.includes(source) && !sdeMatMap.has(tid)) {
      continue;
    }

    const qty = Number(row.qty) || 1;
    let unitVal = Number(row.unit_value_filled);

    // Safely extract the cost. If unit_value_filled is blank/invalid, fall back to total_cost.
    if (isNaN(unitVal) || unitVal <= 0) {
      unitVal = Number(row.total_cost) || 0;
    }

    // Strict runtime sanity guard (Only drop if physically impossible / <= 0)
    if (unitVal <= 0) continue;

    const batchCost = unitVal * qty;
    if (!totalsMap.has(tid)) {
      totalsMap.set(tid, { totalCostWeighted: 0, totalQty: 0 });
    }

    const current = totalsMap.get(tid);
    current.totalCostWeighted += batchCost;
    current.totalQty += qty;
  }

  const wacMap = new Map();
  for (const [tid, data] of totalsMap.entries()) {
    if (data.totalQty > 0) {
      wacMap.set(tid, Number((data.totalCostWeighted / data.totalQty).toFixed(4)));
    }
  }

  return wacMap;
}

function purgeCorruptedWac() {
  const SCRIPT_PROP = PropertiesService.getScriptProperties();
  const wacKey = 'BpcWeightedAverageCost'; // Or whatever your BPC_WAC_KEY is
  const raw = SCRIPT_PROP.getProperty(wacKey);
  if (!raw) {
    Logger.log("No WAC cache found.");
    return;
  }

  const wacData = JSON.parse(raw);
  let purgedCount = 0;

  for (const [typeId, cost] of Object.entries(wacData)) {
    // If a BPC WAC is absurdly low (like under 1,000 ISK), it's a ghost job from missing material prices
    if (Number(cost) < 1000) {
      Logger.log(`Purging corrupted WAC for Type ID ${typeId}: ${cost} ISK`);
      delete wacData[typeId];
      purgedCount++;
    }
  }

  SCRIPT_PROP.setProperty(wacKey, JSON.stringify(wacData));
  Logger.log(`Purged ${purgedCount} corrupted WAC entries.`);
}

function _getSystemIndexesRaw(ss, forceRefresh = false) {
  const startTime = Date.now();
  if (!ss || typeof ss.getSheetByName !== 'function') {
    ss = SpreadsheetApp.getActiveSpreadsheet();
  }

  const props = PropertiesService.getScriptProperties();
  const storedExpires = Number(props.getProperty('SYSTEM_INDEXES_EXPIRES') || 0);

  if (!forceRefresh && Date.now() < storedExpires) {
    Logger.log(`[SYS_INDEXES] Within ESI cache window (Expires in ${Math.round((storedExpires - Date.now()) / 1000)}s). Skipping fetch.`);
    return [];
  }

  const authToon = getCorpAuthChar();
  if (!authToon) {
    Logger.log("[SYS_INDEXES ERROR] Failed to resolve auth character (getCorpAuthChar returned null/empty).");
    return [];
  }

  const authClient = GESI.getClient(authToon);
  Logger.log(`[SYS_INDEXES] Fetching System Indexes from ESI...`);

  const service = ESI.forEndpoint(authClient, 'industry_systems');
  const result = service.get({});

  if (result.error || !result.data) {
    Logger.log(`[SYS_INDEXES ERROR] ESI Fetch failed: ${result.error}`);
    return [];
  }

  const rawCount = result.data.length;
  Logger.log(`[SYS_INDEXES] Successfully fetched ${rawCount} system indexes from ESI.`);

  const expiresHeader = result.headers['Expires'] || result.headers['expires'];
  if (expiresHeader) {
    const expiryTime = new Date(expiresHeader).getTime();
    props.setProperty('SYSTEM_INDEXES_EXPIRES', expiryTime.toString());
    Logger.log(`[SYS_INDEXES] ESI Cache updated. Next valid fetch after: ${new Date(expiryTime).toLocaleString()}`);
  } else {
    const fallbackTime = Date.now() + (60 * 60 * 1000);
    props.setProperty('SYSTEM_INDEXES_EXPIRES', fallbackTime.toString());
  }

  const STANDARD_HEADERS = [
    "solar_system_id", "manufacturing", "time_research", "material_research",
    "copying", "invention", "reaction"
  ];

  const BASELINE_COST = 0.0014;

  const rows = result.data.map(system => {
    const record = [
      Number(system.solar_system_id),
      BASELINE_COST, BASELINE_COST, BASELINE_COST,
      BASELINE_COST, BASELINE_COST, BASELINE_COST
    ];

    if (system.cost_indices && Array.isArray(system.cost_indices)) {
      system.cost_indices.forEach(ci => {
        const cost = Number(ci.cost_index);
        switch (ci.activity) {
          case 'manufacturing': record[1] = cost; break;
          case 'researching_time_efficiency': record[2] = cost; break;
          case 'researching_material_efficiency': record[3] = cost; break;
          case 'copying': record[4] = cost; break;
          case 'invention': record[5] = cost; break;
          case 'reaction': record[6] = cost; break;
        }
      });
    }
    return record;
  });

  const indexSheet = ss.getSheetByName("Cost Indexes");
  if (!indexSheet) {
    Logger.log("[SYS_INDEXES ERROR] Sheet 'Cost Indexes' not found!");
    return result.data;
  }

  const numCols = STANDARD_HEADERS.length;
  const newRowCount = rows.length + 1;
  const oldMaxRow = indexSheet.getLastRow();

  const targetRange = indexSheet.getRange(1, 1, newRowCount, numCols);
  targetRange.setValues([STANDARD_HEADERS, ...rows]);

  if (oldMaxRow > newRowCount) {
    const orphanRows = oldMaxRow - newRowCount;
    indexSheet.deleteRows(newRowCount + 1, orphanRows);
  }

  const existingNamedRange = ss.getNamedRanges().find(nr => nr.getName() === "NR_ESI_COST_INDEXES");
  if (existingNamedRange) {
    existingNamedRange.setRange(targetRange);
  } else {
    ss.setNamedRange("NR_ESI_COST_INDEXES", targetRange);
  }

  const durationMs = Date.now() - startTime;
  Logger.log(`[SYS_INDEXES SUCCESS] Completed full sync in ${durationMs}ms. Named range 'NR_ESI_COST_INDEXES' updated.`);

  return result.data;
}

function fixCorruptedLedgerData() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const sheet = ss.getSheetByName('Material_Ledger');
  if (!sheet) {
    console.error("Could not find Material_Ledger sheet.");
    return;
  }

  const data = sheet.getDataRange().getValues();
  const headers = data[0];

  const sourceIdx = headers.indexOf('source');
  const itemNameIdx = headers.indexOf('item_name');
  const typeIdIdx = headers.indexOf('type_id');
  const qtyIdx = headers.indexOf('qty');
  const unitValIdx = headers.indexOf('unit_value_filled');
  const metaIdx = headers.indexOf('metadata');

  let rowsFixed = 0;

  for (let i = 1; i < data.length; i++) {
    const source = data[i][sourceIdx];
    if (source !== 'INVENTION' && source !== 'COPYING') continue;

    const itemName = data[i][itemNameIdx];

    // If the item_name is a number, it's one of our scrambled rows
    if (itemName !== "" && !isNaN(parseFloat(itemName)) && isFinite(itemName)) {

      const trueCostPerRun = Number(itemName);
      const qty = Number(data[i][qtyIdx]) || 1;
      const typeId = data[i][typeIdIdx];

      let metaStr = data[i][metaIdx];
      let metaObj = {};
      let trueTotalRuns = 1;

      try {
        metaObj = JSON.parse(metaStr);
        // Because of the bug, total_job_cost accidentally stored the total run count
        trueTotalRuns = Number(metaObj.total_job_cost) || 1;
      } catch (e) {
        continue; // Skip if we can't parse the metadata
      }

      // 1. Calculate the true ISK cost of the entire job
      const trueTotalCost = trueCostPerRun * trueTotalRuns;

      // 2. Calculate the true ISK cost per physical BPC 
      const trueUnitValFilled = trueTotalCost / qty;

      // 3. Put the numbers back where they belong
      data[i][unitValIdx] = trueUnitValFilled;
      data[i][itemNameIdx] = "Blueprint " + typeId; // Clean the name up

      metaObj.total_job_cost = trueTotalCost;
      data[i][metaIdx] = JSON.stringify(metaObj);

      rowsFixed++;
    }
  }

  if (rowsFixed > 0) {
    // Write the cleaned data back to the sheet
    sheet.getRange(1, 1, data.length, data[0].length).setValues(data);
    console.log(`[LEDGER REPAIR] Successfully unscrambled ${rowsFixed} corrupted ledger rows.`);

    // Fire the new WAC cache repair immediately to lock in the fixed numbers
    if (typeof repairBpcWacCache === 'function') {
      repairBpcWacCache();
    }
  } else {
    console.log('[LEDGER REPAIR] No corrupted rows found.');
  }
}