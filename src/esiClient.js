function esiReset() {
  ESI.reset();
}

var ESI = (function () {
  const ESI_CONFIG = {
    PROP_GOOGLE_QUOTA: 'GOOGLE_QUOTA_EXHAUSTED',
    PROP_CCP_PENALTY: 'CCP_ESI_PENALTY_UNTIL'
  };

  const _log = (typeof LoggerEx !== 'undefined') ? LoggerEx.withTag('ESI') : console;

  function _getLockStatus() {
    const _props = PropertiesService.getScriptProperties();
    try {
      if (_props.getProperty(ESI_CONFIG.PROP_GOOGLE_QUOTA) === 'true') {
        return { locked: true, type: 'GOOGLE' };
      }

      const penaltyUntil = _props.getProperty(ESI_CONFIG.PROP_CCP_PENALTY);
      if (penaltyUntil) {
        if (Date.now() < Number(penaltyUntil)) {
          return { locked: true, type: 'CCP' };
        } else {
          _props.deleteProperty(ESI_CONFIG.PROP_CCP_PENALTY);
          _log.info("ESI_MODULE: CCP Penalty timer expired. Resuming operations.");
        }
      }
      return { locked: false, type: null };
    } catch (e) {
      return { locked: true, type: 'UNKNOWN' };
    }
  }



  function _reset() {
    const _props = PropertiesService.getScriptProperties();
    _props.deleteProperty(ESI_CONFIG.PROP_GOOGLE_QUOTA);
    _props.deleteProperty(ESI_CONFIG.PROP_CCP_PENALTY);
    _log.info("ESI_MODULE: All Quotas and Penalties reset.");
  }

  /**
   * ROBUST FETCH ALL V2.6 (CAPPED RETRIES & FIXED MATH)
   */
  function _robustFetchAll(requests, chunkSize = 50, maxRetries = 3) {
    const finalResponses = new Array(requests.length).fill(null);
    const lastResponses = new Array(requests.length).fill(null);
    const lockStatus = _getLockStatus();

    if (lockStatus.locked) {
      throw new Error(`ABORT: Fetch blocked by ${lockStatus.type} Quota Lock.`);
    }

    let indexedRequests = requests.map((req, idx) => ({ req, originalIndex: idx }));

    for (let i = 0; i < indexedRequests.length; i += chunkSize) {
      const chunk = indexedRequests.slice(i, i + chunkSize);
      let attempts = 0;
      let currentChunk = [...chunk];

      while (attempts < maxRetries && currentChunk.length > 0) {
        attempts++;
        let fetchPayload = currentChunk.map(item => item.req);
        let responses;

        try {
          responses = UrlFetchApp.fetchAll(fetchPayload);
        } catch (e) {
          // 1. Catch ACTUAL Fatal Daily Exhaustion
          if (e.message.includes('one day') || e.message.includes('Daily Limit') || e.message.includes('too many times')) {
            const _props = PropertiesService.getScriptProperties();
            const propKey = (typeof ESI_CONFIG !== 'undefined' && ESI_CONFIG.PROP_GOOGLE_QUOTA) ? ESI_CONFIG.PROP_GOOGLE_QUOTA : 'DEAD_SWITCH_QUOTA';
            _props.setProperty(propKey, 'true');
            throw new Error("FATAL: Google Apps Script Daily URL Fetch Quota Exhausted.");
          }

          // 2. Catch Transient Rate Limits & Network Errors
          (_log?.warn || console.warn)(`[ESI NETWORK] fetchAll exception: ${e.message}. Retrying chunk (Attempt ${attempts}/${maxRetries}).`);

          if (attempts >= maxRetries) {
            throw new Error(`FATAL: Network request failed after ${maxRetries} retries. Exception: ${e.message}`);
          }

          const waitMs = (Math.pow(2, attempts) * 1000) + Math.floor(Math.random() * 1000);
          Utilities.sleep(waitMs);
          continue;
        }

        const nextChunk = [];
        let lowestErrorLimit = 100;
        let sleepForReset = 0;
        let ccpHardBlock = false;

        responses.forEach((res, index) => {
          const code = res.getResponseCode();
          const headers = res.getHeaders();
          const originalIndex = currentChunk[index].originalIndex;

          lastResponses[originalIndex] = res;

          const errRemain = Number(headers['X-Esi-Error-Limit-Remain'] || headers['x-esi-error-limit-remain'] || 100);
          const errReset = Number(headers['X-Esi-Error-Limit-Reset'] || headers['x-esi-error-limit-reset'] || 0);

          if (code !== 404 && errRemain < lowestErrorLimit) {
            lowestErrorLimit = errRemain;
            sleepForReset = errReset;
          }

          if (code === 420) {
            ccpHardBlock = true;
          }

          if (code === 200 || code === 404) {
            finalResponses[originalIndex] = res;
          } else if (code === 429 || code >= 500) {
            nextChunk.push(currentChunk[index]);
          } else {
            finalResponses[originalIndex] = res;
          }
        });

        if (ccpHardBlock) {
          const _props = PropertiesService.getScriptProperties();
          const penaltyDuration = (sleepForReset * 1000) + 10000;
          const propKey = (typeof ESI_CONFIG !== 'undefined' && ESI_CONFIG.PROP_CCP_PENALTY) ? ESI_CONFIG.PROP_CCP_PENALTY : 'ESI_CCP_PENALTY';
          _props.setProperty(propKey, String(Date.now() + penaltyDuration));
          throw new Error(`FATAL: CCP Error Limit Reached (HTTP 420). Imposing ${sleepForReset}s penalty cooldown.`);
        } else if (lowestErrorLimit < 15) {
          const waitMs = (sleepForReset * 1000) + 2000;
          (_log?.warn || console.warn)(`[ESI LIMIT] Error limit dropped to ${lowestErrorLimit}. Sleeping ${waitMs}ms.`);
          Utilities.sleep(waitMs);
        } else if (nextChunk.length > 0) {
          const baseBackoff = Math.pow(2, attempts) * 1000;
          const jitter = Math.floor(Math.random() * 1000);
          const waitMs = baseBackoff + jitter;
          (_log?.warn || console.warn)(`[ESI RETRY] Chunk hit ${nextChunk.length} transient errors. Retrying in ${waitMs}ms (Attempt ${attempts}/${maxRetries}).`);
          Utilities.sleep(waitMs);
        }

        currentChunk = nextChunk;
      }

      currentChunk.forEach(item => {
        if (!finalResponses[item.originalIndex]) {
          finalResponses[item.originalIndex] = lastResponses[item.originalIndex];
          if (lastResponses[item.originalIndex]) {
            (_log?.error || console.error)(`[ESI FATAL] Request failed after ${maxRetries} retries. Final HTTP Code: ${lastResponses[item.originalIndex].getResponseCode()}`);
          } else {
            (_log?.error || console.error)(`[ESI FATAL] Request failed completely. No response object captured.`);
          }
        }
      });
    }

    return finalResponses;
  }

  function forEndpoint(authClient, endpoint) {
    const client = authClient.setFunction(endpoint);

    function _request(method, options) {
      const lockStatus = _getLockStatus();
      if (lockStatus.locked) {
        return { error: `Blocked: ${lockStatus.type} Quota is locked.`, data: null, headers: {} };
      }

      const params = (options && options.params) || {};
      const payload = (options && options.payload);
      const req1 = client.buildRequest({ ...params, page: 1 });
      const fetchObj = {
        url: req1.url,
        method: method,
        headers: req1.headers,
        muteHttpExceptions: true
      };

      if (payload && method.toLowerCase() === 'post') {
        fetchObj.payload = JSON.stringify(payload);
        fetchObj.contentType = 'application/json';
      }

      const responses = _robustFetchAll([fetchObj]);
      const initialResp = responses[0];

      if (!initialResp || initialResp.getResponseCode() !== 200) {
        const code = initialResp ? initialResp.getResponseCode() : 'No Response';
        if (code === 404) {
          return { error: '404', data: null, headers: initialResp.getHeaders() };
        }
        return {
          error: `Initial fetch failed: ${code}`,
          data: null,
          headers: initialResp ? initialResp.getHeaders() : {}
        };
      }

      let allData = JSON.parse(initialResp.getContentText());

      if (method.toLowerCase() === 'get') {
        const headers = initialResp.getHeaders();
        const maxPages = Number(headers['X-Pages'] || headers['x-pages'] || 1);

        if (maxPages > 1) {
          const requests = [];
          for (let p = 2; p <= maxPages; p++) {
            const req = client.buildRequest({ ...params, page: p });
            requests.push({ url: req.url, method: 'get', headers: req.headers, muteHttpExceptions: true });
          }

          const paginatedResponses = _robustFetchAll(requests);
          let paginationFailed = false;

          paginatedResponses.forEach((res, idx) => {
            if (res && res.getResponseCode() === 200) {
              allData = allData.concat(JSON.parse(res.getContentText()));
            } else {
              paginationFailed = true;
              _log.error(`PAGINATION ERROR: Page ${idx + 2} of ${maxPages} dropped completely after maximum retries.`);
            }
          });

          if (paginationFailed) {
            return {
              error: "Fetch aborted: One or more data pages failed to load entirely.",
              data: allData,
              headers: initialResp ? initialResp.getHeaders() : {}
            };
          }
        }
      }

      return { error: null, data: allData, headers: initialResp.getHeaders() };
    }

    function _getBatch(batchParams) {
      const lockStatus = _getLockStatus();
      if (lockStatus.locked) {
        return batchParams.map(() => ({ error: `Blocked: ${lockStatus.type} Quota is locked.`, data: null, headers: {} }));
      }

      const requests = batchParams.map(params => {
        const req = client.buildRequest({ ...params, page: 1 });
        return { url: req.url, method: 'get', headers: req.headers, muteHttpExceptions: true };
      });

      const responses = _robustFetchAll(requests);

      return responses.map(res => {
        if (!res) return { error: 'ERR_ESI', data: null, headers: {} };
        const code = res.getResponseCode();
        const headers = res.getHeaders();

        if (code === 404) return { error: '404', data: null, headers: headers };
        if (code !== 200) return { error: `HTTP_${code}`, data: null, headers: headers };

        try {
          const data = JSON.parse(res.getContentText());
          return { error: null, data: data, headers: headers };
        } catch (e) {
          return { error: 'PARSE_ERROR', data: null, headers: headers };
        }
      });
    }

    return {
      get: (params) => _request('get', { params: params }),
      post: (payload) => _request('post', { payload: payload }),
      getBatch: (batchParams) => _getBatch(batchParams)
    };
  }

  return {
    forEndpoint: forEndpoint,
    isLocked: function () { return _getLockStatus().locked; },
    getLockStatus: _getLockStatus,
    reset: _reset
  };
})();