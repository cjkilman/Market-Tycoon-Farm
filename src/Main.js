// Critical Note
// Posted Buy orders labled Quantity Left
// Market Order Book is Listed Volume



// Global Property Service
const SCRIPT_PROPS = PropertiesService.getScriptProperties();

// --- CONFIGURATION SECTION ---

function GET_SDE_CONFIG() {
  return [
    { name: "SDE_invTypes", file: "invTypes.csv", cols: ["typeID", "groupID", "typeName", "volume", "marketGroupID", "basePrice", "portionSize", "metaLevel"] },
    { name: "SDE_invGroups", file: "invGroups.csv", cols: null },
    { name: "SDE_invCategories", file: "invCategories.csv", cols: null },
    { name: "SDE_invMarketGroups", file: "invMarketGroups.csv", cols: null },
    { name: "SDE_staStations", file: "staStations.csv", cols: null },
    { name: "SDE_industryActivity", file: "industryActivity.csv", cols: null },
    { name: "SDE_industryActivityProducts", file: "industryActivityProducts.csv", cols: null },
    { name: "SDE_industryActivityProbabilities", file: "industryActivityProbabilities.csv", cols: ["typeID", "activityID", "productTypeID", "probability"] },
    { name: "SDE_invTypeMaterials", file: "invTypeMaterials.csv", cols: null },
    { name: "SDE_Bonuses", file: "specializedReprocessingBonuses.csv", cols: null },
    { name: "SDE_SkillMap", file: "SDE_oreProcessingGroups.csv", cols: null },
    { name: "SDE_invMetaTypes", file: "invMetaTypes.csv", cols: ["typeID", "metaGroupID", "parentTypeID"], cols: null },
    // --- THE APPS SCRIPT OVERHEAD HOOK ---
    // Links your new Python custom export module directly to your spreadsheet automation pipeline
    { name: "SDE_Encryptor_Matrix", file: "SDE_Encryptor_Matrix.csv", cols: ["typeID", "typeName", "probModifier", "runModifier", "meModifier", "teModifier"] }
  ];
}

function GET_UTILITY_CONFIG() {
  return {
    sheetName: "Utility",
    range: "B3:C3"
  };
}

// --- MENU & UI ---

function onOpen() {
  SpreadsheetApp.getUi()
    .createMenu('⚓ Engine Room')
    .addItem('🔄 Sync Restock & NeedToBuy', 'triggerRestockSync')
    .addItem('🖨️ Import Contracts Manually', 'trigger_runContractLedgerPhase')
    .addItem('♻️ Refresh Formula Flags', 'refreshData')
    .addSeparator()
    .addItem('📥 Commit Reprocess to Ledger', 'trigger_reprocessItemsToLedger') // Added here for manual control

    .addSeparator()
    .addItem('📊 Update SDE Database', 'sde_job_START')
    .addItem('🛠️ Rebuild Control Sheet', 'updateControlSheet')
    .addItem('Generate Projected Build Costs', 'trigger_runUnifiedTycoonPipeline')
    .addToUi();
}

function updateControlSheet() {
  // 1. THE BOUNCER: STRICT SCRIPT LOCK
  const scriptLock = LockService.getScriptLock();
  if (!scriptLock.tryLock(30000)) {
    console.warn("ABORT: updateControlSheet is already running. Bouncing overlapping trigger.");
    return;
  }

  const SCRIPT_PROP = PropertiesService.getScriptProperties();
  const GLOBAL_STATE_KEY = 'GLOBAL_SYSTEM_STATE';
  const ss = SpreadsheetApp.getActiveSpreadsheet();

  try {
    // 2. SAFETY CHECK
    if (typeof isSdeJobRunning !== 'undefined' && isSdeJobRunning()) {
      console.warn("updateControlSheet skipped: SDE Job is running.");
      return;
    }

    // 3. MAINTENANCE MODE & ANESTHESIA
    SCRIPT_PROP.setProperty(GLOBAL_STATE_KEY, 'MAINTENANCE');
    ss.toast("Orchestrator Paused (Maintenance Mode)", "System Status");
    console.log("System entered MAINTENANCE mode.");

    // ANESTHESIA: Kill the formulas
    if (typeof pauseSheet !== 'undefined') pauseSheet(ss);

    // --- CONFIGURATION ---
    const CONFIG = {
      ITEM_SHEET_NAME: 'Item List',
      LOCATION_SHEET_NAME: 'Location List',
      CONTROL_SHEET_NAME: 'Market_Control',
      SDE_SHEET_NAME: 'SDE_invTypes',
      ITEM_ID_HEADERS: ['type_id', 'TypeID', 'Type ID', 'Item ID'],
      ITEM_NAME_HEADERS: ['Item Name', 'TypeName', 'Type Name', 'Name'],
      LOC_HEADERS: ['Station', 'System', 'Region']
    };

    const itemSheet = ss.getSheetByName(CONFIG.ITEM_SHEET_NAME);
    const locationSheet = ss.getSheetByName(CONFIG.LOCATION_SHEET_NAME);
    const controlSheet = ss.getSheetByName(CONFIG.CONTROL_SHEET_NAME);
    const sdeSheet = ss.getSheetByName(CONFIG.SDE_SHEET_NAME);

    if (!itemSheet || !locationSheet || !controlSheet) throw new Error("Missing required sheets.");

    // =================================================================
    // 4. READ ITEMS (Upgraded: Name-Only & Blank Row Safe)
    // =================================================================
    const itemDataRaw = itemSheet.getDataRange().getValues();
    if (itemDataRaw.length < 2) throw new Error("Item sheet is empty.");

    let itemHeaderRowIdx = -1, nameColIdx = -1, idColIdx = -1;

    // Scan first 10 rows for headers
    for (let r = 0; r < Math.min(10, itemDataRaw.length); r++) {
      const row = itemDataRaw[r].map(c => String(c).trim().toLowerCase());
      CONFIG.ITEM_ID_HEADERS.forEach(h => {
        if (row.indexOf(h.toLowerCase()) > -1) {
          idColIdx = row.indexOf(h.toLowerCase());
          itemHeaderRowIdx = r;
        }
      });
      CONFIG.ITEM_NAME_HEADERS.forEach(h => {
        if (row.indexOf(h.toLowerCase()) > -1) {
          nameColIdx = row.indexOf(h.toLowerCase());
          itemHeaderRowIdx = r; // Ensure header row is set even if only Name column exists
        }
      });

      // Break early if we found at least the Name column
      if (nameColIdx > -1) break;
    }

    if (itemHeaderRowIdx === -1 || nameColIdx === -1) {
      throw new Error("Could not find an Item Name header in Item List.");
    }

    const rawItems = [];

    // Pre-load the SDE Map since we are strictly relying on names
    let typeMap = new Map();
    if (sdeSheet) {
      const sdeVals = sdeSheet.getRange('A2:C' + sdeSheet.getLastRow()).getValues();
      typeMap = new Map(sdeVals.map(r => [String(r[2]).trim().toLowerCase(), r[0]]));
    }

    // Process every row
    for (let i = itemHeaderRowIdx + 1; i < itemDataRaw.length; i++) {
      // Skip completely blank rows (plank lines) safely
      if (!itemDataRaw[i] || itemDataRaw[i].join('').trim() === '') continue;

      let val = idColIdx > -1 ? Number(itemDataRaw[i][idColIdx]) : 0;
      let name = String(itemDataRaw[i][nameColIdx]).trim().toLowerCase();

      // If we happen to have a valid Number ID, push it
      if (!isNaN(val) && val > 0) {
        rawItems.push(val);
      }
      // Otherwise, map the Name to an ID using the SDE
      else if (name) {
        if (typeMap.has(name)) {
          rawItems.push(typeMap.get(name));
        } else {
          console.warn(`Unmapped Item Name ignored: ${name}`);
        }
      }
    }

    const uniqueItemIds = Array.from(new Set(rawItems));
    console.log(`Found ${uniqueItemIds.length} unique items.`);

    if (uniqueItemIds.length === 0) {
      ss.toast("Error: No items found or mapped. Check Item List names.", "Failed");
      return;
    }

    // =================================================================
    // 5. READ LOCATIONS
    // =================================================================
    const locDataRaw = locationSheet.getDataRange().getValues();
    const locHeaderRowIdx = 4; // Row 5
    const locSet = new Set();

    if (locDataRaw.length > locHeaderRowIdx) {
      const headerRow = locDataRaw[locHeaderRowIdx].map(c => String(c).trim().toLowerCase());
      const colMap = {};
      CONFIG.LOC_HEADERS.forEach(h => colMap[h] = headerRow.indexOf(h.toLowerCase()));

      for (let i = locHeaderRowIdx + 1; i < locDataRaw.length; i++) {
        const row = locDataRaw[i];
        CONFIG.LOC_HEADERS.forEach(type => {
          const idx = colMap[type];
          if (idx > -1) {
            const val = row[idx];
            if (val && !isNaN(val) && Number(val) > 0) locSet.add(`${type}|${val}`);
          }
        });
      }
    }

    const locations = Array.from(locSet).map(s => {
      const parts = s.split('|');
      return { type: parts[0], id: Number(parts[1]) };
    });

    console.log(`Found ${locations.length} unique locations (Markets).`);

    // =================================================================
    // 6. PREPARE DATA
    // =================================================================
    const dedupedOutput = [];
    const timestamp = new Date().toISOString();
    for (const loc of locations) {
      for (const itemId of uniqueItemIds) {
        dedupedOutput.push([itemId, loc.type, loc.id, timestamp]);
      }
    }

    dedupedOutput.sort((a, b) => (a[2] !== b[2]) ? a[2] - b[2] : (a[1] !== b[1]) ? a[1].localeCompare(b[1]) : a[0] - b[0]);

    // OPTIMIZATION: Use clearContents to avoid destructive grid wiping
    controlSheet.clearContents();
    controlSheet.getRange(1, 1, 1, 4).setValues([['type_id', 'location_type', 'location_id', 'last_updated']]);

    // =================================================================
    // 7. EXECUTE WRITE
    // =================================================================
    const safeBatchWrite = (targetSheet, data, startRow, startCol) => {
      const SOFT_LIMIT_MS = 280000;
      const startTime = new Date().getTime();
      const CHUNK_SIZE = 5000;
      let rowsWritten = 0;

      for (let i = 0; i < data.length; i += CHUNK_SIZE) {
        if ((new Date().getTime() - startTime) > SOFT_LIMIT_MS) {
          return { success: false, rows: rowsWritten, reason: "TIME_LIMIT" };
        }
        const chunk = data.slice(i, i + CHUNK_SIZE);
        if (chunk.length > 0 && chunk[0] && chunk[0].length > 0) {
          targetSheet.getRange(startRow + i, startCol, chunk.length, chunk[0].length).setValues(chunk);
          rowsWritten += chunk.length;
          Utilities.sleep(50);
        }
      }
      return { success: true, rows: rowsWritten };
    };

    const writeResult = safeBatchWrite(controlSheet, dedupedOutput, 2, 1);

    if (writeResult.success) {
      ss.toast(`Success! Rebuilt ${dedupedOutput.length} rows.`, "Control Sheet");
      console.log(`Rebuild Complete. Total Rows: ${dedupedOutput.length} | Items: ${uniqueItemIds.length} | Locations: ${locations.length}`);
    } else {
      ss.toast(`Partial Write: ${writeResult.rows} rows. Reason: ${writeResult.reason}`, "Warning");
    }

  } catch (e) {
    console.error("Control Sheet Rebuild Failed: " + e.message);
    ss.toast("Rebuild Failed. See Logs.", "Error");
  } finally {
    // =================================================================
    // 8. RESTORE ORCHESTRATOR & WAKE UP & RELEASE LOCK
    // =================================================================
    if (typeof wakeUpSheet !== 'undefined') wakeUpSheet(ss);
    SCRIPT_PROP.setProperty(GLOBAL_STATE_KEY, 'RUNNING');
    console.log("System State restored to RUNNING.");

    // Release the hard lock
    scriptLock.releaseLock();
  }
}

function NUKE_AND_REFETCH() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();

  // 2. Re-run your loader with the forceRefresh flag enabled
  NUKE_LOADING_ISSUES(true, ss);

  console.log("Nuke and Refetch Complete. Fresh data is incoming.");
}

function NUKE_AND_CACHE() {

  const ss = SpreadsheetApp.getActiveSpreadsheet();

  let status = executeWithTryLock(() => NUKE_LOADING_ISSUES(true, ss), "NUKE_LOADING_ISSUES", 10000);

  if (status) {
    console.log("Nuke and Cache Complete.");
  } else {
    console.warn("Nuke and Cache skipped: Could not acquire lock or system is in maintenance.");
  }
}

function NUKE_LOADING_ISSUES(forceRefresh = false, providedSS = null) {
  const d = new Date();
  if (d.getUTCHours() === 11 && d.getUTCMinutes() < 16) {
    console.log("[Maintenance] EVE Downtime active. Pausing cycle.");
    return;
  }
  const force = forceRefresh === true;

  // --- 1. CHEAPEST CALLS FIRST (Zero Sheet Service Time) ---
  const props = PropertiesService.getScriptProperties();
  const storedExpires = Number(props.getProperty('CORP_ORDERS_EXPIRES') || 0);

  if (!force && Date.now() < storedExpires) {
    console.log("Corp Orders: Within 20m ESI cache window. Skipping fetch. (0 Sheet Quota Used)");
    return true;
  }

  // --- 2. CHECK API LOCKOUT ---
  const lockStatus = typeof checkNetworkLock === 'function' ? checkNetworkLock() : { locked: false, type: null };
  if (lockStatus.locked) {
    (LoggerEx?.error || console.error)(`KICKOFF ABORTED: ${lockStatus.type} limit is active. Run masterNetworkReset() to clear.`);
    return;
  }

  // --- 3. WAKE THE BEAST / RESOLVE SPREADSHEET ---
  console.log("Cache expired or forced. Resolving SpreadsheetService...");

  let ss = providedSS;
  if (!ss || typeof ss.getSheetByName !== 'function') {
    ss = SpreadsheetApp.getActiveSpreadsheet();
  }

  const authToon = getCorpAuthChar(ss);
  if (!authToon) {
    console.error("[ERROR] Could not find authorized character.");
    return false;
  }

  console.log(`Starting Precision Data Injection for ${authToon}...`);

  // --- 4. THE FETCH & VALIDATION ---
  try {
    const fetchResponse = _fetchCorpOrdersConcurrently(authToon, force);

    if (fetchResponse.status === "LOCKED") {
      console.warn("Quota dead. Orchestrator idling.");
      return false;
    }

    if (fetchResponse.status === "SKIPPED") {
      console.log("[INFO] Fetch bypassed by internal cache guard.");
      return true;
    }

    if (fetchResponse.status !== "SUCCESS") {
      console.warn(`[WARN] Fetch failed: ${fetchResponse.message}. Aborting injection.`);
      return false;
    }

    const fullData = fetchResponse.data;

    if (!fullData || fullData.length <= 1) {
      console.warn("[WARN] Fetch returned zero data rows. Nuke aborted to prevent blanking sheet.");
      return false;
    }

    const orderSheet = ss.getSheetByName("CorpOrdersCalc");
    if (!orderSheet) {
      console.error("[ERROR] 'CorpOrdersCalc' sheet missing.");
      return false;
    }

    const numRows = fullData.length;
    const numCols = fullData[0].length;
    const currentMaxRows = orderSheet.getMaxRows();

    // --- 5. MINIMAL GRID EXPANSION ---
    if (currentMaxRows < numRows + 1) {
      orderSheet.insertRowsAfter(currentMaxRows, (numRows + 5) - currentMaxRows);
    }

    // --- 6. ATOMIC SWAP ---
    orderSheet.getRange(2, 2, currentMaxRows - 1, numCols).clearContent();

    const targetRange = orderSheet.getRange(2, 2, numRows, numCols);
    targetRange.setValues(fullData);

    // --- 7. SAFE NAMED RANGE OVERWRITE ---
    const rangeName = "corp_unsorted_orders";
    const existingNr = ss.getNamedRanges().find(nr => nr.getName() === rangeName);

    if (existingNr) {
      existingNr.setRange(targetRange);
    } else {
      ss.setNamedRange(rangeName, targetRange);
    }

    console.log(`[SUCCESS] Wrote ${numRows - 1} data rows. Updated Named Range.`);
    return true;

  } catch (e) {
    console.error("[ERROR] Corp Orders Injection Failed: " + e.message);
    return false;
  }
}

/**
 * Generates List for Dumping Profitable Overstocks to Buy Orders
 * - DYNAMIC: Uses Named Range 'g_market_settings' for EPS_PRICE.
 * - ROI TARGET: Bottom Buy Price calculates based on A9 Minimal Margin floor (tax-adjusted).
 * - SWEEP TARGET: Grabs high-margin items meeting or exceeding B9 threshold (25%-30%+).
 * - LEGACY FLUSH: Cross-references NR_PROJECTED_BUILD_COSTS (Col 6 Market Cost) to flush stale legacy stock
 *                 at >= 0% net break-even when replacement cost drops >= 10% below old acquisition cost.
 * - FILTER: Never shows losses. Stagnant items bypass margins only if liquidate is Checked.
 * - MOMENTUM: Uses MACD memory cache to identify SPIKES and CRASHES for tactical dumping.
 */
function generateDumpToBuyOrder(ss, fullData) {
  const TARGET_SHEET = 'Dump to Buy';
  const CORP_ORDERS_SHEET = 'CorpOrdersCalc';
  const MIN_LEGACY_OVERHANG_PCT = 0.10; // Require >= 10% cost drop before waiving A9 margin floor

  if (!ss) ss = SpreadsheetApp.getActiveSpreadsheet();
  const sheet = ss.getSheetByName(TARGET_SHEET);
  const corpOrdersSheet = ss.getSheetByName(CORP_ORDERS_SHEET);
  if (!sheet) return new Set();

  const clean = (v) => (typeof v === 'number') ? v : parseFloat(String(v || 0).replace(/[^0-9.-]/g, '')) || 0;

  // --- 1. FETCH MARKET SETTINGS, MACD RADAR & PROJECTED MARKET COSTS ---
  const settingsMap = typeof getMarketSettingsMap === 'function' ? getMarketSettingsMap(ss) : new Map();
  const epsPrice = settingsMap.get("EPS_PRICE") || 0.01;
  const macdMap = typeof getMACDMap === 'function' ? getMACDMap(ss) : new Map();

  // Load Col 3 (Cost), Col 6 (Market Cost), and Col 7 (Legacy Spread %) from NR_PROJECTED_BUILD_COSTS
  const projMarketMap = new Map();
  try {
    const projRange = ss.getRangeByName("NR_PROJECTED_BUILD_COSTS");
    if (projRange) {
      const projData = projRange.getValues();
      for (let i = 1; i < projData.length; i++) {
        const tid = Number(projData[i][0]);
        if (tid > 0) {
          projMarketMap.set(tid, {
            blendedCost: clean(projData[i][2]),
            marketCost: clean(projData[i][5]),
            legacySpread: clean(projData[i][6])
          });
        }
      }
    }
  } catch (e) { }

  // --- 2. DYNAMIC PARAMETER SCANNER ---
  const parseMargin = (val, fallback) => {
    let num = parseFloat(String(val).replace(/[^0-9.-]/g, ''));
    if (isNaN(num)) return fallback;
    return num > 1 ? num / 100 : num;
  };

  let filterMinMargin = parseMargin(sheet.getRange("A9").getValue(), 0.15);
  let filterMaxMargin = parseMargin(sheet.getRange("B9").getValue(), 0.30);

  const paramData = sheet.getRange("B4:B40").getValues();
  let filterGroupName = "";
  let minDaysInventory = null;
  let targetDaysInventory = null;
  let liquidateStagnant = false;

  for (let i = 0; i < paramData.length - 1; i++) {
    const label = String(paramData[i][0]).trim().toLowerCase();
    const nextVal = paramData[i + 1][0];

    if (label.includes("group slection") || label.includes("group selection")) {
      filterGroupName = String(nextVal || "").toLowerCase().trim();
    } else if (label.includes("min days of inventory")) {
      minDaysInventory = parseFloat(nextVal) || 7;
    } else if (label.includes("target days of inventory")) {
      targetDaysInventory = parseFloat(nextVal) || 31;
    } else if (label.includes("liquidate stagnet") || label.includes("liquidate stagnant")) {
      liquidateStagnant = (nextVal === true || String(nextVal).toUpperCase() === "TRUE");
    }
  }

  // Use Min Days if configured for Dump-to-Buy cap, otherwise fall back to Target Days or 7
  const hubDaysBuyTarget = minDaysInventory || targetDaysInventory || 7;

  let tax = 0.036;
  try {
    tax = ss.getRangeByName("TAX_RATE")?.getValue() || 0.036;
  } catch (e) { }

  // IMMEDIATE SELL TO BUY ORDER = NO BROKER FEE. TAX ONLY.
  const netMultiplier = 1 - Number(tax);

  // --- 3. CORP SAFETY CHECK ---
  const activeCorpBuyOrders = new Set();
  if (corpOrdersSheet) {
    const corpData = corpOrdersSheet.getDataRange().getValues();
    const cH = corpData[1] || [];
    const tIdx = cH.indexOf("type_id");
    const bIdx = cH.indexOf("is_buy") > -1 ? cH.indexOf("is_buy") : cH.indexOf("is_buy_order");

    if (tIdx > -1 && bIdx > -1) {
      for (let i = 2; i < corpData.length; i++) {
        const isBuy = corpData[i][bIdx];
        if (isBuy === true || String(isBuy).toUpperCase() === "TRUE") {
          activeCorpBuyOrders.add(Number(corpData[i][tIdx]));
        }
      }
    }
  }

  // --- 4. DYNAMIC HEADERS ---
  const marginPercentLabel = (filterMinMargin * 100).toFixed(0) + "%";
  const headerLabels = [[
    "Item Name",
    "Bottom Buy (" + marginPercentLabel + ")",
    "Manufacturing Projected",
    "Effective Cost",
    "Hub Buy Price",
    "Real Margin",
    "Hub Capped Qty",
    "Total Dump ISK",
    "Trend"
  ]];
  sheet.getRange("C4:K4").setValues(headerLabels).setFontWeight("bold").setBackground("#f3f3f3");

  // --- 5. SOURCE DATA & PROCESSING ---
  const sourceData = fullData || (typeof getOverviewData === 'function' ? getOverviewData(ss) : []);
  if (!sourceData || sourceData.length === 0) return new Set();

  const headers = sourceData[0];
  const col = {
    id: headers.indexOf("type_id"),
    item: headers.indexOf("Item Name"),
    group: headers.indexOf("Group"),
    effCost: headers.indexOf("Effective Cost"),
    effVelocity: headers.indexOf("Effective Daily Velocity (u/d)"),
    buildNow: headers.indexOf("Manufacturing Projected Unit Cost"),
    maxBuy: headers.indexOf("Hub Buy Price"),
    whQty: headers.indexOf("Warehouse Qty"),
    signal: headers.indexOf("Signal")
  };

  const rawData = sourceData.slice(1);
  const dumpResults = [];

  for (let i = 0; i < rawData.length; i++) {
    const r = rawData[i];
    const typeId = Number(r[col.id]);
    const name = r[col.item];
    if (!name || activeCorpBuyOrders.has(typeId)) continue;

    const group = String(r[col.group] || "").toLowerCase().trim();
    if (filterGroupName && filterGroupName !== "manufacturing" && group !== filterGroupName) continue;

    const hubBuy = clean(r[col.maxBuy]);
    const effCost = clean(r[col.effCost]);
    const buildNow = clean(r[col.buildNow]);
    const signal = String(r[col.signal] || "").toUpperCase();
    const velocity = clean(r[col.effVelocity]);
    const projInfo = projMarketMap.get(typeId) || { blendedCost: 0, marketCost: 0, legacySpread: 0 };

    // Reality floor protects old/seeded cost basis so you never dump at a realized loss
    let realityFloor = (effCost > epsPrice) ? effCost : ((buildNow > 0) ? buildNow : 0);
    if (realityFloor === 0 || hubBuy < epsPrice) continue;

    // Pure tax-adjusted financial reality against your actual cost floor
    const margin = ((hubBuy * netMultiplier) - realityFloor) / realityFloor;

    // Measure how much cheaper fresh replacement stock is vs. old/seeded cost basis
    const legacySpreadPct = projInfo.marketCost > 0
      ? (realityFloor - projInfo.marketCost) / projInfo.marketCost
      : 0;
    const isLegacyOverhang = legacySpreadPct >= MIN_LEGACY_OVERHANG_PCT;

    // Bottom Buy calculates the tax-adjusted price needed to hit your A9 baseline floor
    const bottomBuyPrice = realityFloor * (1 + filterMinMargin) / netMultiplier;

    // Gate: Normal/minor-drift items must clear A9 floor; true Legacy Overhang (>=10%) clears at >= 0% break-even
    const minRequiredMargin = isLegacyOverhang ? 0 : filterMinMargin;
    if (margin < minRequiredMargin && !liquidateStagnant) continue;

    const marketReplMargin = projInfo.marketCost > 0
      ? ((hubBuy * netMultiplier) - projInfo.marketCost) / projInfo.marketCost
      : margin;

    // --- FILTERING LOGIC & HYBRID MACD ---
    let passesFilter = false;
    let trendOutput = signal || "-";

    let isSpiking = false;
    let isCrashing = false;
    if (macdMap.has(typeId)) {
      const radar = macdMap.get(typeId);
      isSpiking = radar.isSpiking;
      isCrashing = radar.isCrashing;
    }

    const isStagnant = signal.includes("STAGNANT") || signal.includes("NO VOLUME");

    // 1. DEAD STOCK / LIQUIDATION OVERRIDE
    if (isStagnant && liquidateStagnant) {
      if (margin >= 0) {
        passesFilter = true;
        trendOutput = "DEAD STOCK (BAILOUT)";
      }
    } else if (margin >= filterMaxMargin) {
      // 2. STANDARD SWEEP TRIGGER: Hits B9 (25%-30%+)
      passesFilter = true;
      if (isSpiking) {
        trendOutput = "SPIKING (TAX TRADERS)";
      } else if (isCrashing) {
        trendOutput = "CRASHING (LIQUIDATE)";
      } else {
        trendOutput = "HEALTHY (DUMP)";
      }
    } else if (isLegacyOverhang && margin >= 0 && (isSpiking || marketReplMargin >= filterMaxMargin)) {
      // 3. LEGACY FLUSH TRIGGER: Replacement cost dropped >= 10% below old stock basis,
      //    replacement margin clears B9 (or MACD spikes), and old stock clears >= 0% break-even
      passesFilter = true;
      trendOutput = isSpiking ? "LEGACY FLUSH (SPIKE)" : "LEGACY FLUSH (RESET)";
    }

    if (passesFilter && margin < 5.0) {
      const warehouseQty = clean(r[col.whQty]);
      const marketCap = Math.floor(velocity * hubDaysBuyTarget);

      let dumpQty = 0;
      if (marketCap > 0) {
        dumpQty = Math.min(warehouseQty, marketCap);
      } else if (isStagnant && liquidateStagnant) {
        dumpQty = warehouseQty;
      }

      if (dumpQty > 0) {
        dumpResults.push([
          name,
          bottomBuyPrice,
          buildNow || "",
          effCost,
          hubBuy,
          margin,
          dumpQty,
          (hubBuy * dumpQty),
          trendOutput
        ]);
      }
    }
  }

  // --- 6. OUTPUT ---
  dumpResults.sort((a, b) => b[7] - a[7]);

  const START_ROW = 5;
  const initialMaxRows = sheet.getMaxRows();
  const neededRows = START_ROW + dumpResults.length - 1;

  if (neededRows > initialMaxRows) {
    sheet.insertRowsAfter(initialMaxRows, neededRows - initialMaxRows);
  }

  const currentMaxRows = sheet.getMaxRows();
  if (currentMaxRows >= START_ROW) {
    sheet.getRange(START_ROW, 3, currentMaxRows - START_ROW + 1, 9).clearContent();
  }

  if (dumpResults.length > 0) {
    sheet.getRange(START_ROW, 3, dumpResults.length, 9).setValues(dumpResults);
    sheet.getRange(START_ROW, 8, dumpResults.length, 1).setNumberFormat("0.00%");
  }

  const dumpedSet = new Set();
  dumpResults.forEach(row => dumpedSet.add(row[0]));
  return dumpedSet;
}



var overviewDataCache = null;

/**
 * Get the OverviewData Table Range
 * @param {*} ss 
 * @returns 
 */
const getOverviewData = (ss) => {
  if (!ss) ss = SpreadsheetApp.getActiveSpreadsheet();
  if (overviewDataCache) return overviewDataCache;
  const dataSheet = ss.getSheetByName('MarketOverviewData');
  if (!dataSheet) return [];

  const lastRow = dataSheet.getLastRow();
  const startRow = 3; // Shifted to 3 to capture the Header Row
  const startCol = 2; // Column B

  const numRows = lastRow - startRow + 1;
  if (numRows <= 0) return [];

  const numCols = dataSheet.getLastColumn() - startCol + 1;
  overviewDataCache = dataSheet.getRange(startRow, startCol, numRows, numCols).getValues();
  return overviewDataCache;
};

function triggerRestockSync() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  ss.toast("Attempting to secure lock...", "Engine Room", 3);

  const success = executeWithTryLock(() => {
    const cache = CacheService.getScriptCache();
    ss.toast("Nitro Sync: Ingesting RAM...", "Engine Room", 5);

    try {
      cache.put('MANUAL_SYNC_ACTIVE', 'TRUE', 300); // 5 min timeout

      // NITRO MOVE: Load memory once
      const fullData = getOverviewData(ss);

      // 1. DUMP ENGINE
      const dumpedItems = generateDumpToBuyOrder(ss, fullData) || new Set();

      // 2. BUY/RESTOCK ENGINES
      generateNeedToBuyQuery(ss, fullData, dumpedItems);
      generateRestockItemsOnHand(ss, fullData);
      generatePVPTrap(ss, fullData);

      // 3. CONSOLIDATION
      generateConsolidatedRequirements(ss);

      ss.toast("Sync Complete.", "Engine Room", 3);
      return true;
    } catch (e) {
      console.error("CRITICAL FAILURE: " + e.toString() + "\nStack: " + e.stack);
      ss.toast("Sync failed: " + e.message, "Engine Room Error");
      return false;
    } finally {
      cache.remove('MANUAL_SYNC_ACTIVE');
    }
  }, 'triggerRestockSync', 30000);

  if (success === false) {
    ss.toast("System is currently busy or locked. Try again in a moment.", "Sync Blocked", 8);
  }
}

/**
 * FIXED: Optimized respondToEdit 
 * - Prevents DEADLINE_EXCEEDED by using CacheService.
 * - Fixes the "Top-Down" bug by only pulling data when needed.
 * - Added a check to ensure fullData isn't empty before processing.
 */
function respondToEdit(e) {
  if (!e || !e.range || !e.source) return;

  // 1. HIGH-SPEED DEBOUNCE (Fixes Deadline Errors)
  // CacheService is 10x faster than PropertiesService
  const cache = CacheService.getScriptCache();
  if (cache.get('editing_lock')) return;
  cache.put('editing_lock', 'true', 2); // 2-second lock

  // 2. QUICK GUARDS
  const col = e.range.columnStart;
  if (col > 2) return; // Exit immediately if edit is not in Col A or B

  const sheet = e.range.getSheet();
  const sheetName = sheet.getName();
  const ss = e.source;

  // 3. LAZY LOADING (The Bug Fix)
  // We only pull the heavy overview data if we are on a relevant sheet.
  const targetSheets = ['Need To Buy', 'Restock Items On Hand', 'Dump to Buy'];
  if (!targetSheets.includes(sheetName)) return;

  const fullData = getOverviewData(ss);
  if (!fullData || fullData.length === 0) {
    console.warn("respondToEdit: Overview Data is empty, skipping logic.");
    return;
  }

  // 4. EXECUTE LOGIC
  if (sheetName === 'Need To Buy') {
    const dumpedItems = generateDumpToBuyOrder(ss, fullData);
    generateNeedToBuyQuery(ss, fullData, dumpedItems);
  }
  else if (sheetName === 'Restock Items On Hand') {
    generateRestockItemsOnHand(ss, fullData);
  }
  else if (sheetName === 'Dump to Buy') {
    const dumpedItems = generateDumpToBuyOrder(ss, fullData);
    generateNeedToBuyQuery(ss, fullData, dumpedItems);
    generateRestockItemsOnHand(ss, fullData);
  }
}


// Set up PVP Trap Orders (Instant Buy-Wall Dumps)
function generatePVPTrap(ss, fullData) {
  const TARGET_SHEET = 'PVP Trap';
  const AUDIT_SHEET = 'Audit items';

  if (!ss) ss = SpreadsheetApp.getActiveSpreadsheet();
  const sheet = ss.getSheetByName(TARGET_SHEET);
  const auditSheet = ss.getSheetByName(AUDIT_SHEET);
  const settings = getMarketSettingsMap(ss);
  const minOrderValue = settings.get("Min Order Value") || 500000;

  if (!sheet || !auditSheet) return;

  // Robust cleaner with percentage support
  const clean = (v) => {
    if (typeof v === 'number') return v;
    if (!v) return 0;
    const str = String(v).trim();
    const isPct = str.includes('%');
    const cleaned = parseFloat(str.replace(/[^0-9.-]/g, '')) || 0;
    return isPct && cleaned > 1 ? cleaned / 100 : cleaned;
  };

  // Settings Pull
  const bCol = sheet.getRange("A1:B45").getValues();
  const seedDays = clean(bCol[38][0]) || 4;

  let minROI = clean(bCol[7][1]) || 0;
  if (minROI > 1) minROI /= 100;

  let priceDeviationPct = clean(sheet.getRange("A6").getValue()) || 0;
  if (priceDeviationPct > 1) priceDeviationPct /= 100;

  let tax = 0.036;
  try {
    tax = Number(ss.getRangeByName("TAX_RATE")?.getValue()) || 0.036;
  } catch (e) { }
  const netMultiplier = 1 - tax;

  // --- NITRO LOAD ---
  const rawDataValues = fullData || getOverviewData(ss);
  if (!rawDataValues || rawDataValues.length === 0) return;

  const headers = rawDataValues[0];
  const rawData = rawDataValues.slice(1);

  const getIdx = (name) => headers.indexOf(name);
  const safeGet = (row, name, defaultVal = "") => {
    const idx = getIdx(name);
    return (idx > -1 && row[idx] !== undefined) ? row[idx] : defaultVal;
  };

  const auditValues = auditSheet.getDataRange().getValues();
  const auditMap = new Map(auditValues.slice(1).map(r => [String(r[0]), String(r[1]).toUpperCase() === 'TRUE']));

  const col = {
    item: getIdx("Item Name"),
    targetGoal: getIdx("Target"),
    sellQty: getIdx("Posted Sell Quantity"),
    whQty: getIdx("Warehouse Qty"),
    effVel: getIdx("Effective Daily Velocity (u/d)"),
    hubSell: getIdx("Hub Sell Price"),
    sellAct: getIdx("Sell Action"),
    customPrice: getIdx("Custom Price"),
    hubBuy: getIdx("Hub Buy Price"),
    mktQty: getIdx("Total Market Quantity"),
    effCost: getIdx("Effective Cost"),
    mfgCost: getIdx("Manufacturing Unit Cost"),
    projCost: getIdx("Manufacturing Projected Unit Cost"),
    mktCost: getIdx("Market Build Cost"),
    signal: getIdx("Signal"),
    sales30d: getIdx("30d Sales")
  };

  const OUT_HEADERS = [
    "Item Name", "Posting Price", "Hub Sell Price", "Quantity", "Total Value", "Delta Sell", "Delta Buy",
    "Warehouse Level", "Pending Orders", "Total Market Quantity", "Warehouse Qty", "Acquisition (30d)",
    "Effective Daily Velocity (u/d)", "30-day traded volume", "Listed Volume (Feed Sell)",
    "Feed Days of Book", "Hub Median Buy", "Effective Cost", "Sell Action", "Buy Action", "Sell Quantity"
  ];

  let resultRows = [];

  for (let r of rawData) {
    const rawName = String(r[col.item] || "");
    if (!rawName) continue;

    const signal = String(r[col.signal] || "").toUpperCase();
    const isSpikeOrTrap = signal.includes("TRAP") || signal.includes("SURGE");
    const sellAction = String(r[col.sellAct] || "").toUpperCase();

    const sales30 = (col.sales30d > -1) ? clean(r[col.sales30d]) : 1;

    // --- NOISE FILTER 1: Drop the Crashes & Dead-Cat Bounces ---
    if (sellAction.includes("CRASH") || sellAction.includes("THIN")) continue;

    // --- NOISE FILTER 2: Micro-Volume Assassin ---
    if (isSpikeOrTrap && sales30 < 5) continue;

    if (!isSpikeOrTrap) {
      if (sellAction.includes("SATURATED") || sellAction.includes("SKIP") || sellAction.includes("HOLD") || sellAction.includes("IGNORE")) {
        continue;
      }
      if (auditMap.get(rawName) !== true) continue;
    }

    const warehouseStock = clean(r[col.whQty]);
    const currentMarket = clean(r[col.sellQty]);
    const velocity = clean(r[col.effVel]);
    const targetGoal = clean(r[col.targetGoal]);

    let targetNeeded = velocity * seedDays;
    let finalSellAction = "TRAP: FILL BUY";

    // --- MACD TRAP DEFENSE ---
    if (signal.includes("TRAP")) {
      targetNeeded = velocity * 3;
      finalSellAction = "TRAP: FILL BUY (TRAP)";
    } else if (signal.includes("STAGNANT")) {
      finalSellAction = "TRAP: FILL BUY (STAGNANT)";
    }

    if (targetGoal > 0) targetNeeded = Math.min(targetNeeded, targetGoal);

    let gap = Math.max(0, targetNeeded - currentMarket);
    let finalQuantity = Math.round(Math.min(gap, warehouseStock));

    if (finalQuantity <= 0) continue;

    const hubSell = clean(r[col.hubSell]);
    const hubBuy = clean(r[col.hubBuy]);

    // Cost hierarchy: Effective Cost -> Projected Build Cost -> Manufacturing Unit Cost
    const effCost = clean(r[col.effCost]);
    const projCost = col.projCost > -1 ? clean(r[col.projCost]) : 0;
    const mfgCost = clean(r[col.mfgCost]);
    const mktCost = col.mktCost > -1 ? clean(r[col.mktCost]) : 0;
    const baseCost = effCost > 0 ? effCost : (projCost > 0 ? projCost : mfgCost);
    if (baseCost <= 0) continue;

    // Legacy Overhang Flush: if Market Build Cost is lower than legacy baseCost,
    // allow instant buy-wall dump at >= 0% net break-even on baseCost as long as
    // replacement cost (mktCost) clears full minROI net of tax.
    const isLegacyOverhang = mktCost > 0 && baseCost > mktCost;
    const standardFloor = (baseCost * (1 + minROI)) / netMultiplier;
    const legacyFlushFloor = Math.max(baseCost / netMultiplier, (mktCost * (1 + minROI)) / netMultiplier);
    const floorPrice = isLegacyOverhang ? legacyFlushFloor : standardFloor;

    // TARGET ACQUIRED: The Buy Wall clears our floor
    if (hubBuy >= floorPrice) {
      if (isLegacyOverhang && hubBuy < standardFloor) {
        finalSellAction = "TRAP: LEGACY FLUSH";
      }

      let postPrice = 0;
      const manualPrice = clean(r[col.customPrice]);

      if (manualPrice > 0) {
        postPrice = manualPrice;
      } else {
        // STRATEGIC FIX: Price the dump exactly at the Buy Order price for instant liquidity
        postPrice = hubBuy;
      }

      postPrice = Math.round(postPrice * 100) / 100;
      const totalOrderValue = finalQuantity * postPrice;

      if (manualPrice <= 0 && totalOrderValue < minOrderValue && currentMarket !== 0) continue;

      resultRows.push([
        rawName, postPrice, hubSell, finalQuantity, totalOrderValue,
        safeGet(r, "Delta Sell"), safeGet(r, "Delta Buy"), safeGet(r, "Warehouse Level"),
        safeGet(r, "Pending Orders"), safeGet(r, "Total Market Quantity", col.mktQty > -1 ? r[col.mktQty] : 0), warehouseStock,
        safeGet(r, "Acquisition Velocity (u/d)"), velocity, safeGet(r, "30-day traded volume"),
        safeGet(r, "Listed Volume (Feed Sell)"), safeGet(r, "Feed Days of Book"),
        hubBuy, baseCost,
        finalSellAction,
        safeGet(r, "Buy Action"), currentMarket
      ]);
    }
  }

  // Final Write to Sheet
  const maxRows = Math.max(1, sheet.getLastRow());
  if (maxRows >= 3) {
    sheet.getRange(3, 3, maxRows - 2, 21).clearContent();
  }

  sheet.getRange(3, 3, 1, 21).setValues([OUT_HEADERS]).setFontWeight("bold");

  if (resultRows.length > 0) {
    sheet.getRange(4, 3, resultRows.length, 21).setValues(resultRows);
  }
}

/**
 * CONSOLIDATED NEED TO BUY QUERY (OPTIMIZED)
 * Fixes: Stock Logic, Header Alignment, Removed Manufacturing Hangar, Performance Tuning.
 */
function generateNeedToBuyQuery(ss, fullData, dumpedItems = new Set()) {
  const TARGET_SHEET_NAME = 'Need To Buy';
  ss = ss || SpreadsheetApp.getActiveSpreadsheet();
  const sheet = ss.getSheetByName(TARGET_SHEET_NAME);
  if (!sheet) return;

  // Faster number parser: skips regex if already a number
  const parseNum = (v) => {
    if (typeof v === 'number') return v;
    if (!v) return 0;
    return parseFloat(String(v).replace(/[^0-9.-]/g, '')) || 0;
  };

  // 1. Headers
  sheet.getRange(4, 3, 1, 15)
    .setValues([["Item Name", "Snag Qty", "Entry Cost", "Reprocessed Value", "Order Cost", "Unit Profit", "Total Profit", "My Market Qty", "Volume (30d)", "Signal", "Warehouse Qty", "Margin (Net)", "Buy Action", "Slots", "Runs"]])
    .setFontWeight("bold")
    .setBackground("#d1e7dd")
    .setHorizontalAlignment("center");

  // 2. Setup Config & Rates
  const fee = Number(ss.getRangeByName("FEE_RATE")?.getValue()) || 0.01;
  const tax = Number(ss.getRangeByName("TAX_RATE")?.getValue()) || 0.036;
  const rateMultiplier = 1 + fee + tax;

  const rawDataValues = fullData || (typeof getOverviewData === 'function' ? getOverviewData(ss) : []);
  if (rawDataValues.length < 2) return;

  const headers = rawDataValues[0];
  const marketRows = rawDataValues.slice(1);
  const filters = sheet.getRange('B5:B26').getValues();

  const cfg = {
    minDays: parseNum(filters[0][0]),
    targetDays: parseNum(filters[2][0]) || 7,
    minMargin: parseNum(filters[4][0]) > 1 ? parseNum(filters[4][0]) / 100 : parseNum(filters[4][0]) || 0,
    limit: filters[14][0] === "No Limit" ? 5000 : (parseInt(filters[14][0], 10) || 5000),
    ignoreGroups: (filters[21][0] || "").toLowerCase().split(',').map(s => s.trim()).filter(Boolean)
  };

  // Dynamic Column Mapping (O(1) lookups)
  const col = {};
  headers.forEach((h, i) => col[h] = i);

  const cName = col["Item Name"];
  const cGroup = col["Group"];
  const cBuyQty = col["Quantity Left"];
  const cSellQty = col["Posted Sell Quantity"];
  const cPending = col["Pending Orders"];
  const cVol30 = col["30-day traded volume"];
  const cVel = col["Effective Daily Velocity (u/d)"];
  const cWh = col["Warehouse Qty"];
  const cBuildNow = col["Manufacturing Projected Unit Cost"];
  const cEffCost = col["Effective Cost"];
  const cReprocessVal = col["Reprocessed Value"];
  const cBuyAction = col["Buy Action"];
  const cSignal = col["Signal"];
  const cSellPrice = col["Hub Sell Price"];
  const cSales30 = col["30d Sales"];
  const cSales5 = col["5d Sales"];
  const cMarketCost = col["Market Build Cost"];

  const numIgnoreGroups = cfg.ignoreGroups.length;
  let results = [];

  // Single Loop Processing
  for (let i = 0; i < marketRows.length; i++) {
    const row = marketRows[i];
    const name = String(row[cName] || "").trim();

    // Gate 1: Name validation
    if (!name || dumpedItems.has(name) || !name.includes(' ')) continue;

    // Gate 2: Ignore Groups
    if (numIgnoreGroups > 0) {
      const itemGroup = String(row[cGroup] || "").toLowerCase();
      if (cfg.ignoreGroups.some(g => itemGroup.includes(g))) continue;
    }

    // Gate 3: Stock Logic (Process variables only as needed)
    const velocity = parseNum(row[cVel]);
    const whQty = parseNum(row[cWh]);
    const mktQty = parseNum(row[cBuyQty]) + parseNum(row[cSellQty]) + parseNum(row[cPending]);
    const currentStock = whQty + mktQty;

    if (currentStock > Math.ceil(velocity * cfg.minDays)) continue;

    const restockNeed = Math.round(Math.ceil(velocity * cfg.targetDays) - currentStock);
    if (restockNeed <= 0) continue;

    // Gate 4: Cost & Profit Calculation (Use Market Build Cost for reset builds)
    const buildNow = parseNum(row[cBuildNow]);
    const marketCost = cMarketCost !== undefined ? parseNum(row[cMarketCost]) : 0;
    const rawBuyAction = String(row[cBuyAction] || "BUY").toUpperCase();
    const isResetBuild = rawBuyAction.includes("RESET") && marketCost > 0;
    const entryCost = isResetBuild ? marketCost : (buildNow > 0 ? buildNow : parseNum(row[cEffCost]));
    if (entryCost <= 0) continue; // Prevent division by zero

    const sellPrice = parseNum(row[cSellPrice]);
    const unitProfit = (sellPrice / rateMultiplier) - entryCost;
    const rawMargin = unitProfit / entryCost;

    // Momentum Multiplier
    const sales30 = cSales30 !== undefined ? (parseNum(row[cSales30]) || 1) : 1;
    const sales5 = cSales5 !== undefined ? (parseNum(row[cSales5]) || 1) : 1;
    const momentum = sales30 > 0 ? (sales5 / sales30) : 1;

    let netMargin = rawMargin * momentum;

    const signal = String(row[cSignal] || "").toUpperCase();
    const isTrap = signal.includes("TRAP");

    if (isTrap || signal.includes("STAGNANT")) {
      netMargin *= 0.5;
    }

    // Gate 5: Minimum Margin Check
    if (netMargin < cfg.minMargin) continue;

    const buyAction = isTrap ? "SKIP (TRAP)" : rawBuyAction;
    const totalProfit = unitProfit * restockNeed;

    results.push({
      data: [
        name, restockNeed, entryCost, parseNum(row[cReprocessVal]),
        restockNeed * entryCost, unitProfit, totalProfit,
        mktQty, parseNum(row[cVol30]), signal || "-", whQty,
        netMargin, buyAction, "", ""
      ],
      profitKey: totalProfit
    });
  }

  // Final Output Formatting
  results.sort((a, b) => b.profitKey - a.profitKey);

  const outputLength = Math.min(results.length, cfg.limit);
  const output = new Array(outputLength);
  for (let i = 0; i < outputLength; i++) {
    output[i] = results[i].data;
  }

  const lastRow = Math.max(sheet.getLastRow(), 5);

  if (lastRow >= 5) {
    sheet.getRange(5, 3, lastRow - 4, 15).clearContent();
  }

  if (outputLength > 0) {
    sheet.getRange(5, 3, outputLength, 15).setValues(output);
  }
}

// Set up Orders to Posting Sell Orders on the Market
function generateRestockItemsOnHand(ss, fullData) {
  const TARGET_SHEET = 'Restock Items On Hand';
  const AUDIT_SHEET = 'Audit items';

  if (!ss) ss = SpreadsheetApp.getActiveSpreadsheet();

  const sheet = ss.getSheetByName(TARGET_SHEET);
  const auditSheet = ss.getSheetByName(AUDIT_SHEET);
  const settings = getMarketSettingsMap(ss);

  // RUTHLESS GATE #1: Enforce strict minimum order value
  const minOrderValue = settings.get("Min Order Value") || 500000;

  if (!sheet || !auditSheet) return;

  // Robust cleaner with percentage support
  const clean = (v) => {
    if (typeof v === 'number') return v;
    if (!v) return 0;
    const str = String(v).trim();
    const isPct = str.includes('%');
    const cleaned = parseFloat(str.replace(/[^0-9.-]/g, '')) || 0;
    return isPct && cleaned > 1 ? cleaned / 100 : cleaned;
  };

  // READ METADATA 
  const bCol = sheet.getRange("A1:B45").getValues();
  const seedDays = clean(bCol[38][0]) || 4;

  let minROI = clean(bCol[8][1]) || 0;
  if (minROI > 1) minROI /= 100; // Normalize percentage if string (e.g., 30 -> 0.30)

  let priceDeviationPct = clean(sheet.getRange("A6").getValue()) || 0;
  if (priceDeviationPct > 1) priceDeviationPct /= 100; // Normalize percentage if string (e.g., 1 -> 0.01)

  // Top-Up Restrictor from B6
  let rawTopUp = clean(sheet.getRange("B6").getValue());
  const topUpThreshold = (rawTopUp > 1) ? rawTopUp / 100 : (rawTopUp || 0.75);

  // --- NITRO LOAD ---
  const rawDataValues = fullData || getOverviewData(ss);
  if (!rawDataValues || rawDataValues.length === 0) return;

  const headers = rawDataValues[0];
  const rawData = rawDataValues.slice(1);

  const getIdx = (name) => headers.indexOf(name);
  const safeGet = (row, name, defaultVal = "") => {
    const idx = getIdx(name);
    return (idx > -1 && row[idx] !== undefined) ? row[idx] : defaultVal;
  };

  const auditValues = auditSheet.getDataRange().getValues();
  const auditMap = new Map(auditValues.slice(1).map(r => [String(r[0]), String(r[1]).toUpperCase() === 'TRUE']));

  const col = {
    item: getIdx("Item Name"),
    typeId: getIdx("type_id"),
    targetGoal: getIdx("Target"),
    sellQty: getIdx("Posted Sell Quantity"),
    whQty: getIdx("Warehouse Qty"),
    effVel: getIdx("Effective Daily Velocity (u/d)"),
    hubSell: getIdx("Hub Sell Price"),
    sellAct: getIdx("Sell Action"),
    customPrice: getIdx("Custom Price"),
    hubBuy: getIdx("Hub Buy Price"),
    mktQty: getIdx("Total Market Quantity"),
    effCost: getIdx("Effective Cost"),
    mfgCost: getIdx("Manufacturing Unit Cost"),
    signal: getIdx("Signal"),
    sales30d: getIdx("30d Sales"),
    sales5d: getIdx("5d Sales")
  };

  const OUT_HEADERS = [
    "Item Name", "Posting Price", "Hub Sell Price", "Quantity", "Total Value", "Delta Sell", "Delta Buy",
    "Warehouse Level", "Pending Orders", "Total Market Quantity", "Warehouse Qty", "Acquisition (30d)",
    "Effective Daily Velocity (u/d)", "30-day traded volume", "Listed Volume (Feed Sell)",
    "Feed Days of Book", "Hub Median Buy", "Effective Cost", "Sell Action", "Buy Action", "Sell Quantity"
  ];

  let resultRows = [];

  for (let r of rawData) {
    const rawName = String(r[col.item] || "");
    if (!rawName) continue;

    const signal = String(r[col.signal] || "").toUpperCase();
    const isSpikeOrTrap = signal.includes("TRAP") || signal.includes("SURGE");
    const sellAction = String(r[col.sellAct] || "").toUpperCase();

    // Pull 30-day sales volume
    const sales30 = (col.sales30d > -1) ? clean(r[col.sales30d]) : 1;

    // --- NOISE FILTER 1: Drop Crashes & Thin Markets ---
    if (sellAction.includes("CRASH") || sellAction.includes("THIN")) {
      continue;
    }

    // --- NOISE FILTER 2: Micro-Volume Assassin ---
    if (isSpikeOrTrap && sales30 < 5) {
      continue;
    }

    // Bypass standard skip filters if it is a validated spike/trap
    if (!isSpikeOrTrap) {
      if (sellAction.includes("SATURATED") || sellAction.includes("SKIP") || sellAction.includes("HOLD") || sellAction.includes("IGNORE")) {
        continue;
      }
      if (auditMap.get(rawName) !== true) continue;
    }

    const warehouseStock = clean(r[col.whQty]);
    const currentMarket = clean(r[col.sellQty]);
    const velocity = clean(r[col.effVel]);
    const targetGoal = clean(r[col.targetGoal]);
    const manualPrice = clean(r[col.customPrice]);

    // RUTHLESS GATE #2: Velocity Check
    if (velocity < 1 && manualPrice <= 0) continue;

    // --- MOMENTUM THROTTLE (CORRECTED TIME-WINDOW MATH) ---
    // Compare 5d daily velocity against 30d daily velocity ((sales5/5) / (sales30/30) = (sales5 * 6) / sales30)
    const sales5 = (col.sales5d > -1) ? clean(r[col.sales5d]) : 0;
    let momentum = (sales30 > 0) ? ((sales5 * 6) / sales30) : 1;

    // Safety clamps: Never throttle below 25% exposure, max 150%
    momentum = Math.min(Math.max(momentum, 0.25), 1.5);

    // Apply momentum to restocking target
    let targetNeeded = Math.ceil(velocity * seedDays * momentum);
    let finalSellAction = sellAction;

    // MACD TRAP DEFENSE
    if (signal.includes("TRAP")) {
      targetNeeded = Math.ceil(velocity * 3); // Override with 3-day short exposure
      finalSellAction = sellAction ? `${sellAction} (TRAP)` : "WARNING (TRAP)";
    }

    if (targetGoal > 0) targetNeeded = Math.min(targetNeeded, targetGoal);

    // RUTHLESS GATE #3: Top-Up Restrictor
    if (currentMarket > (targetNeeded * topUpThreshold)) continue;

    let gap = targetNeeded - currentMarket;
    let finalQuantity = Math.floor(Math.min(gap, warehouseStock));

    if (finalQuantity <= 0) continue;

    let postPrice = 0;
    const hubSell = clean(r[col.hubSell]);

    // REALITY CHECK: Effective vs Manufacturing Cost
    const effCost = clean(r[col.effCost]);
    const mfgCost = clean(r[col.mfgCost]);
    const baseCost = effCost > 0 ? effCost : mfgCost;

    if (manualPrice > 0) {
      postPrice = manualPrice;
    } else {
      let undercutPrice = hubSell * (1 - priceDeviationPct);
      const floorPrice = baseCost * (1 + minROI);

      // MACD LIQUIDATION PROTOCOL 
      if (signal.includes("STAGNANT")) {
        postPrice = undercutPrice;
        finalSellAction = "LIQUIDATE (STAGNANT)";
      } else {
        postPrice = Math.max(undercutPrice, floorPrice);
      }
    }

    postPrice = Math.round(postPrice * 100) / 100;
    const totalOrderValue = finalQuantity * postPrice;

    // RUTHLESS GATE #4: Min Order Value
    if (manualPrice <= 0 && totalOrderValue < minOrderValue) continue;

    resultRows.push([
      rawName, postPrice, hubSell, finalQuantity, totalOrderValue,
      safeGet(r, "Delta Sell"), safeGet(r, "Delta Buy"), safeGet(r, "Warehouse Level"),
      safeGet(r, "Pending Orders"), safeGet(r, "Total Market Quantity", col.mktQty > -1 ? r[col.mktQty] : 0), warehouseStock,
      safeGet(r, "Acquisition Velocity (u/d)"), velocity, safeGet(r, "30-day traded volume"),
      safeGet(r, "Listed Volume (Feed Sell)"), safeGet(r, "Feed Days of Book"),
      clean(r[col.hubBuy]), baseCost,
      finalSellAction,
      safeGet(r, "Buy Action"), currentMarket
    ]);
  }

  // Write Out
  const maxRows = sheet.getLastRow();
  if (maxRows >= 3) {
    sheet.getRange(3, 3, maxRows - 2, 21).clearContent();
  }

  sheet.getRange(3, 3, 1, 21).setValues([OUT_HEADERS]).setFontWeight("bold");

  if (resultRows.length > 0) {
    sheet.getRange(4, 3, resultRows.length, 21).setValues(resultRows);
  }
}

function ON_SDE_START() {
  const ui = SpreadsheetApp.getUi();
  const response = ui.alert('⚠️ Update SDE Database?', 'This will download fresh data and pause the orchestrator. Proceed?', ui.ButtonSet.YES_NO);
  if (response == ui.Button.NO) return false;
  _manageOrchestrator(false);
  return true;
}

function ON_SDE_COMPLETE() {
  _manageOrchestrator(true);
}

function _manageOrchestrator(turnOn) {
  const FUNCTION_NAME = 'masterOrchestrator';
  const allTriggers = ScriptApp.getProjectTriggers();
  allTriggers.forEach(t => { if (t.getHandlerFunction() === FUNCTION_NAME) ScriptApp.deleteTrigger(t); });
  if (turnOn) ScriptApp.newTrigger(FUNCTION_NAME).timeBased().everyMinutes(10).create();
}

function sqlFromHeaderNames(rangeName, queryString, useColNums) {
  let ss = SpreadsheetApp.getActiveSpreadsheet();
  let range = ss.getRangeByName(rangeName) || ss.getRange(rangeName);
  let headers = range.getValues()[0];
  for (var i = 0; i < headers.length; i++) {
    if (headers[i].length < 1) continue;
    var re = new RegExp("\\b" + headers[i] + "\\b", "gm");
    queryString = queryString.replace(re, useColNums ? "Col" + (i + 1) : range.getCell(1, i + 1).getA1Notation().split(/[0-9]/)[0]);
  }
  return queryString;
}