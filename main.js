(function() {
	//#region node_modules/.pnpm/message2call@2.0.3/node_modules/message2call/dist/message2call.js
	var CALL_TYPES;
	(function(CALL_TYPES) {
		CALL_TYPES[CALL_TYPES["REQUEST"] = 0] = "REQUEST";
		CALL_TYPES[CALL_TYPES["RESPONSE"] = 1] = "RESPONSE";
		CALL_TYPES[CALL_TYPES["CALLBACK_REQUEST"] = 2] = "CALLBACK_REQUEST";
		CALL_TYPES[CALL_TYPES["CALLBACK_RESPONSE"] = 3] = "CALLBACK_RESPONSE";
	})(CALL_TYPES || (CALL_TYPES = {}));
	var nextTick = typeof setImmediate == "function" ? setImmediate : typeof queueMicrotask == "function" ? queueMicrotask : (callback) => {
		Promise.resolve().then(callback);
	};
	var generateId = () => Math.random().toString(36).slice(2);
	var proxyCallbacks = /* @__PURE__ */ new Map();
	var Callback = class {
		sendResponse;
		isSendErrorStack;
		constructor(options, sendResponse) {
			this.sendResponse = sendResponse;
			this.isSendErrorStack = options.isSendErrorStack ?? false;
		}
		async handleCallbackRequest(callbackName, args) {
			const handler = proxyCallbacks.get(callbackName);
			if (!handler) {
				this.sendResponse([
					CALL_TYPES.CALLBACK_RESPONSE,
					callbackName,
					{ message: `${callbackName} is released` }
				]);
				return;
			}
			let result;
			try {
				result = await handler(...args);
			} catch (err) {
				this.sendResponse([
					CALL_TYPES.CALLBACK_RESPONSE,
					callbackName,
					{
						message: err.message,
						stack: this.isSendErrorStack ? err.stack : void 0
					}
				]);
				return;
			}
			this.sendResponse([
				CALL_TYPES.CALLBACK_RESPONSE,
				callbackName,
				null,
				result
			]);
		}
	};
	var Local = class {
		events;
		exposeObj;
		sendResponse;
		timeout;
		onCallBeforeParams;
		isSendErrorStack;
		constructor({ exposeObj, events, timeout, onCallBeforeParams, isSendErrorStack }, sendResponse) {
			this.exposeObj = exposeObj;
			this.events = events;
			this.timeout = timeout;
			this.onCallBeforeParams = onCallBeforeParams;
			this.isSendErrorStack = isSendErrorStack;
			this.sendResponse = sendResponse;
		}
		async handleCallbackData(callbackName, timeout, args) {
			return new Promise((resolve, reject) => {
				const handler = ((err, data) => {
					if (handler.timeout) clearTimeout(handler.timeout);
					this.events.delete(callbackName);
					if (err == null) resolve(data);
					else {
						const error = new Error(err.message);
						error.stack = err.stack;
						reject(error);
					}
				});
				this.events.set(callbackName, handler);
				if (timeout) handler.timeout = setTimeout(() => {
					handler.timeout = null;
					handler({ message: "call remote timeout" });
				}, timeout);
				this.sendResponse([
					CALL_TYPES.CALLBACK_REQUEST,
					callbackName,
					args
				]);
			});
		}
		async handleRequest(eventName, path, args, callbacks) {
			let obj = this.exposeObj;
			const name = path.pop();
			for (const _name of path) {
				obj = obj[_name];
				if (obj === void 0) {
					this.sendResponse([
						CALL_TYPES.RESPONSE,
						eventName,
						{ message: `${_name} is not defined` }
					]);
					return;
				}
			}
			if (typeof obj[name] == "function") {
				let result;
				if (callbacks.length) for (const index of callbacks) {
					const context = this;
					const name = args[index];
					args.splice(index, 1, async function(...args) {
						return context.handleCallbackData(name, context.timeout, args);
					});
				}
				try {
					if (this.onCallBeforeParams) args = this.onCallBeforeParams(args);
					result = await obj[name].apply(obj, args);
				} catch (err) {
					this.sendResponse([
						CALL_TYPES.RESPONSE,
						eventName,
						{
							message: err.message,
							stack: this.isSendErrorStack ? err.stack : void 0
						}
					]);
					return;
				}
				this.sendResponse([
					CALL_TYPES.RESPONSE,
					eventName,
					null,
					result
				]);
			} else if (obj[name] === void 0) this.sendResponse([
				CALL_TYPES.RESPONSE,
				eventName,
				{ message: `${name} is not defined` }
			]);
			else this.sendResponse([
				CALL_TYPES.RESPONSE,
				eventName,
				null,
				obj[name]
			]);
		}
	};
	var Remote = class {
		events;
		remoteGroups;
		sendRequest;
		onError;
		timeout;
		constructor(options, sendRequest) {
			this.remoteGroups = /* @__PURE__ */ new Map();
			this.events = options.events;
			this.timeout = options.timeout;
			this.onError = options.onError;
			this.sendRequest = sendRequest;
		}
		handleGroupNextTask(groupName, error) {
			nextTick(() => {
				const group = this.remoteGroups.get(groupName);
				group.handling = false;
				if (group.queue.length) {
					if (error == null) group.queue.shift()[0]();
					else group.queue.shift()[1](error);
				}
			});
		}
		async waitQueue(group, groupName, pathname) {
			if (group.handling) await new Promise((resolve, reject) => {
				group.queue.push([resolve, (error) => {
					reject(error);
					this.onError?.(error, pathname, groupName);
					this.handleGroupNextTask(groupName, error);
				}]);
			});
			group.handling = true;
		}
		async handleData(groupName, pathname, timeout, args) {
			const eventName = `${pathname.join(".")}_${generateId()}`;
			return new Promise((resolve, reject) => {
				const handler = ((err, data) => {
					if (handler.timeout) clearTimeout(handler.timeout);
					this.events.delete(eventName);
					if (err == null) resolve(data);
					else {
						const error = new Error(err.message);
						error.stack = err.stack;
						this.onError?.(error, pathname, groupName);
						reject(error);
					}
				});
				const callbacks = [];
				args = args.map((arg, index) => {
					if (typeof arg === "function") {
						if (!arg.__msg2call_cbname__) throw new Error("callback is not a proxy callback");
						callbacks.push(index);
						return arg.__msg2call_cbname__;
					}
					return arg;
				});
				this.events.set(eventName, handler);
				if (timeout) handler.timeout = setTimeout(() => {
					handler.timeout = null;
					handler({ message: "call remote timeout" });
				}, timeout);
				this.sendRequest([
					CALL_TYPES.REQUEST,
					eventName,
					pathname,
					args,
					callbacks
				]);
			});
		}
		async getData(groupName, pathname, args) {
			let { timeout } = this;
			let isQueue = false;
			if (groupName != null) {
				let group = this.remoteGroups.get(groupName);
				if (group.options.timeout != null) timeout = group.options.timeout;
				if (group.options.queue) {
					isQueue = true;
					await this.waitQueue(group, groupName, pathname);
				}
			}
			let promise = this.handleData(groupName, pathname, timeout, args);
			if (isQueue) promise = promise.then((data) => {
				this.handleGroupNextTask(groupName);
				return data;
			}).catch((error) => {
				this.handleGroupNextTask(groupName, error);
				throw error;
			});
			return promise;
		}
		createProxy(context, groupName, path = []) {
			return new Proxy(function() {}, {
				get: (_target, prop, receiver) => {
					let propName = prop.toString();
					if (prop == "then" && path.length) {
						const r = context.getData(groupName, path, []);
						return r.then.bind(r);
					}
					return context.createProxy(context, groupName, [...path, propName]);
				},
				apply: async (target, thisArg, argumentsList) => context.getData(groupName, path, argumentsList)
			});
		}
		/**
		* create remote proxy object of group calls
		*/
		createRemoteGroup(groupName, options = {}) {
			this.remoteGroups.set(groupName, {
				handling: false,
				queue: [],
				options
			});
			return this.createProxy(this, groupName);
		}
	};
	var createMessage2Call = (options) => {
		const events = /* @__PURE__ */ new Map();
		const timeout = options.timeout ?? 12e4;
		const isSendErrorStack = options.isSendErrorStack ?? false;
		const remote = new Remote({
			events,
			timeout,
			onError: options.onError
		}, (message) => {
			options.sendMessage(message);
		});
		const callback = new Callback(options, (message) => {
			options.sendMessage(message);
		});
		const local = new Local({
			events,
			timeout,
			isSendErrorStack,
			onCallBeforeParams: options.onCallBeforeParams,
			exposeObj: options.exposeObj
		}, (message) => {
			options.sendMessage(message);
		});
		const handleResponse = async (name, err, data) => {
			const handler = events.get(name);
			if (typeof handler == "function") handler(err, data);
		};
		const message = (message) => {
			if (!Array.isArray(message)) throw new Error("message is not array");
			const _message = message;
			switch (_message[0]) {
				case CALL_TYPES.REQUEST:
					local.handleRequest(_message[1], _message[2], _message[3], _message[4]);
					break;
				case CALL_TYPES.CALLBACK_REQUEST:
					callback.handleCallbackRequest(_message[1], _message[2]);
					break;
				case CALL_TYPES.RESPONSE:
				case CALL_TYPES.CALLBACK_RESPONSE: handleResponse(_message[1], _message[2], _message[3]);
			}
		};
		const destroy = () => {
			for (const handler of events.values()) handler({ message: "destroy" });
		};
		return {
			/**
			* remote proxy object
			*/
			remote: remote.createProxy(remote, null),
			/**
			* create remote proxy object of group calls
			*/
			createRemoteGroup: remote.createRemoteGroup.bind(remote),
			/**
			* on message function
			*/
			message,
			/**
			* destroy
			*/
			destroy
		};
	};
	//#endregion
	//#region src/main/shared/constants.ts
	var EXTENSION = {
		storageDir: "@storage",
		extensionDir: "@root"
	};
	//#endregion
	//#region src/main/shared/hostAPI.ts
	var api = require("any-listen");
	var console = {
		log: api.logcat.info,
		error: api.logcat.error,
		warn: api.logcat.warn,
		debug: api.logcat.debug
	};
	var registerResourceAction = api.registerResourceAction;
	var request = api.request;
	var t = api.t;
	var crypto = api.utils.crypto;
	api.utils.iconv;
	api.utils.zlib;
	api.utils.dataConverter;
	var createIsolateContext = api.utils.createIsolateContext;
	var storage = api.storage;
	var configuration = api.configuration;
	var musicUtils = api.musicUtils;
	var command = api.command;
	var app = api.app;
	//#endregion
	//#region src/main/shared/lxSourceManage.ts
	var INFO_NAMES = {
		name: 24,
		description: 36,
		author: 56,
		homepage: 1024,
		version: 36
	};
	var matchInfo = (scriptInfo) => {
		const infoArr = scriptInfo.split(/\r?\n/);
		const rxp = /^\s?\*\s?@(\w+)\s(.+)$/;
		const infos = {};
		for (const info of infoArr) {
			const result = rxp.exec(info);
			if (!result) continue;
			const key = result[1];
			if (INFO_NAMES[key] == null) continue;
			infos[key] = result[2].trim();
		}
		for (const [key, len] of Object.entries(INFO_NAMES)) {
			infos[key] ||= "";
			if (infos[key] == null) infos[key] = "";
			else if (infos[key].length > len) infos[key] = `${infos[key].substring(0, len)}...`;
		}
		return infos;
	};
	var isLikelyLxScript = (scriptRaw) => {
		const trimmed = scriptRaw.trim();
		if (!trimmed || trimmed.length < 30) return false;
		if (/^<!doctype\s+html/i.test(trimmed) || /^<html[\s>]/i.test(trimmed)) return false;
		if (trimmed.startsWith("{") && trimmed.endsWith("}")) return false;
		if (!/^\/\*[\S|\s]+?\*\//.test(trimmed)) return false;
		return /\blx\b|EVENT_NAMES|musicUrl|inited/.test(trimmed);
	};
	var parseScriptInfo = (script) => {
		const result = /^\/\*[\S|\s]+?\*\//.exec(script.trimStart());
		if (!result) throw new Error(t("error.parseScriptInfoFailed"));
		return matchInfo(result[0]);
	};
	var buildBaseDesc = (scriptInfo) => {
		const desc = `${scriptInfo.version ? `${scriptInfo.version.startsWith("v") ? "" : "v"}${scriptInfo.version}` : ""}${scriptInfo.author ? `@${scriptInfo.author}` : ""}`;
		return `${desc ? `[${desc}]` : ""}${scriptInfo.description ? ` ${scriptInfo.description}` : ""}`.trim();
	};
	var URL_TYPE_LABELS = {
		mirror: "镜像",
		github: "原链",
		direct: "直连",
		local: "本地"
	};
	var formatScriptDesc = (info) => {
		const badges = [];
		if (info.upstreamRemoved) badges.push("[上游已移除]");
		if (info.healthStatus === "ok") {
			const detail = [info.workingSources?.length ? info.workingSources.join("/") : info.supportedSources?.length ? info.supportedSources.join("/") : "", typeof info.healthLatencyMs === "number" ? `${info.healthLatencyMs}ms` : ""].filter(Boolean).join(" ");
			badges.push(`🟢 可用${detail ? `(${detail})` : ""}`);
		} else if (info.healthStatus === "partial") badges.push(`🟡 ${info.healthDetail || "仅初始化"}`);
		else if (info.healthStatus === "dead") badges.push(`🔴 ${info.healthDetail || "失效"}`);
		if (info.activeUrlType) badges.push(`[${URL_TYPE_LABELS[info.activeUrlType]}]`);
		if (info.subscriptionName) badges.push(`‹${info.subscriptionName}›`);
		const base = info.baseDesc ?? buildBaseDesc(info);
		return [badges.join(" "), base].filter(Boolean).join(" | ");
	};
	var parseScript = async (fileName, scriptRaw, extra = {}) => {
		const trimmed = scriptRaw.trim();
		if (!isLikelyLxScript(trimmed)) throw new Error(t("error.parseScriptInfoFailed"));
		const scriptInfo = parseScriptInfo(trimmed);
		const md5 = await crypto.md5(trimmed);
		scriptInfo.name ||= extra.name || fileName.replace(/\.js$/i, "");
		const baseDesc = buildBaseDesc(scriptInfo);
		const apiInfo = {
			id: extra.id || (extra.canonicalKey ? `sub_${(await crypto.md5(extra.canonicalKey)).slice(0, 24)}` : md5),
			...scriptInfo,
			allowShowUpdateAlert: true,
			fileName,
			baseDesc,
			fileDesc: baseDesc,
			scriptHash: md5,
			healthStatus: extra.healthStatus ?? "unknown",
			...extra
		};
		apiInfo.name = scriptInfo.name || extra.name || fileName.replace(/\.js$/i, "");
		apiInfo.version = scriptInfo.version;
		apiInfo.author = scriptInfo.author;
		apiInfo.description = scriptInfo.description;
		apiInfo.homepage = scriptInfo.homepage;
		apiInfo.baseDesc = baseDesc;
		apiInfo.scriptHash = md5;
		apiInfo.fileDesc = formatScriptDesc(apiInfo);
		return apiInfo;
	};
	var SCRIPTS_DIR = "scripts";
	var getImportedScripts = async () => {
		return (await configuration.getConfigs(["importedScriptSources"]))[0] ?? [];
	};
	var saveImportedScripts = async (infos) => {
		await configuration.setConfigs({ importedScriptSources: infos });
	};
	var addScript = async (fileName, scriptRaw, extra = {}) => {
		const apiInfo = await parseScript(fileName, scriptRaw, extra);
		const infos = await getImportedScripts();
		const targetInfo = infos.find((info) => info.id === apiInfo.id || info.scriptHash && info.scriptHash === apiInfo.scriptHash);
		if (targetInfo) throw new Error(t("error.duplicateScript", {
			fileName,
			name: targetInfo.name
		}));
		infos.push(apiInfo);
		await storage.writeFile(`${SCRIPTS_DIR}/${apiInfo.id}`, scriptRaw);
		await saveImportedScripts(infos);
		return apiInfo;
	};
	/**
	* 原地新增或更新订阅音源（按 canonicalKey 匹配，保留既有 id 与启用顺序）
	*/
	var upsertScriptInList = async (infos, fileName, scriptRaw, meta) => {
		const trimmed = scriptRaw.trim();
		if (!isLikelyLxScript(trimmed)) throw new Error(t("error.parseScriptInfoFailed"));
		const md5 = await crypto.md5(trimmed);
		const now = Date.now();
		const existingIdx = infos.findIndex((item) => item.canonicalKey && item.canonicalKey === meta.canonicalKey);
		if (existingIdx !== -1) {
			const prev = infos[existingIdx];
			if ((prev.scriptHash || prev.id) === md5) {
				const refreshed = {
					...prev,
					subscriptionId: meta.subscriptionId,
					subscriptionName: meta.subscriptionName,
					sourceUrl: meta.sourceUrl,
					rawUrl: meta.rawUrl,
					mirrorUrls: meta.mirrorUrls,
					activeUrlType: meta.activeUrlType,
					upstreamRemoved: false,
					scriptHash: md5
				};
				refreshed.fileDesc = formatScriptDesc(refreshed);
				infos[existingIdx] = refreshed;
				return {
					status: "unchanged",
					info: refreshed
				};
			}
			const updated = await parseScript(fileName, scriptRaw, {
				id: prev.id,
				name: meta.hintName,
				subscriptionId: meta.subscriptionId,
				subscriptionName: meta.subscriptionName,
				canonicalKey: meta.canonicalKey,
				sourceUrl: meta.sourceUrl,
				rawUrl: meta.rawUrl,
				mirrorUrls: meta.mirrorUrls,
				activeUrlType: meta.activeUrlType,
				upstreamRemoved: false,
				healthStatus: "unknown",
				lastUpdatedAt: now
			});
			await storage.writeFile(`${SCRIPTS_DIR}/${updated.id}`, scriptRaw);
			infos[existingIdx] = updated;
			return {
				status: "updated",
				info: updated
			};
		}
		const created = await parseScript(fileName, scriptRaw, {
			name: meta.hintName,
			subscriptionId: meta.subscriptionId,
			subscriptionName: meta.subscriptionName,
			canonicalKey: meta.canonicalKey,
			sourceUrl: meta.sourceUrl,
			rawUrl: meta.rawUrl,
			mirrorUrls: meta.mirrorUrls,
			activeUrlType: meta.activeUrlType,
			upstreamRemoved: false,
			healthStatus: "unknown",
			lastUpdatedAt: now
		});
		await storage.writeFile(`${SCRIPTS_DIR}/${created.id}`, scriptRaw);
		infos.push(created);
		return {
			status: "added",
			info: created
		};
	};
	var getScript = async (id) => {
		return storage.readFile(`${SCRIPTS_DIR}/${id}`, "utf-8");
	};
	var checkFiles = async (infos) => {
		const files = await storage.listFiles(SCRIPTS_DIR).catch(() => []);
		const ids = infos.map((info) => info.id);
		const removedFiles = files.filter((f) => !ids.includes(f));
		for (const file of removedFiles) await storage.removeFile(`${SCRIPTS_DIR}/${file}`).catch(() => {});
	};
	//#endregion
	//#region src/main/shared/utils.ts
	var verifyUrl = async (url, opts = {}) => {
		const resp = await request(url, {
			...opts,
			headers: {
				...opts.headers ?? {},
				Range: "bytes=0-1"
			},
			needRaw: true
		});
		if (!resp.statusCode || resp.statusCode < 200 || resp.statusCode >= 300) throw new Error(`verify proxy request failed: [${url}] ${resp.statusCode}`);
		return resp.history[resp.history.length - 1];
	};
	//#endregion
	//#region src/main/isolate/exposeObject.ts
	var exposeObject = {
		async request(options) {
			return request(options.url, {
				method: options.method,
				json: options.json,
				binary: options.binary,
				maxRedirect: options.maxRedirect,
				needRaw: options.needRaw,
				query: options.query,
				form: options.form,
				headers: options.headers,
				timeout: options.timeout,
				formdata: options.formdata,
				text: options.text,
				xml: options.xml
			});
		},
		async log(...args) {
			console.log(...args);
		},
		async error(...args) {
			console.error(...args);
		},
		async warn(...args) {
			console.warn(...args);
		},
		async debug(...args) {
			console.debug(...args);
		}
	};
	var INIT_WAIT_TIMEOUT_MS = 8e3;
	var CALL_MUSIC_URL_TIMEOUT_MS = 12e3;
	var withTimeout$1 = async (promise, ms, message) => {
		let timer = null;
		try {
			return await Promise.race([promise, new Promise((_resolve, reject) => {
				timer = setTimeout(() => reject(new Error(message)), ms);
			})]);
		} finally {
			if (timer) clearTimeout(timer);
		}
	};
	var createIsolate = async (scriptInfo, options = {}) => {
		let sources = null;
		let initSettled = false;
		let resolveInit;
		let rejectInit;
		const initPromise = new Promise((resolve, reject) => {
			resolveInit = resolve;
			rejectInit = reject;
		});
		initPromise.catch(() => {});
		const msg2call = createMessage2Call({
			exposeObj: {
				...exposeObject,
				async inited(info, status, errorMessage) {
					if (status === true || status == null) {
						sources = info ?? {};
						console.log(`[${scriptInfo.name}]Init successfully: ${Object.entries(sources).map(([k, v]) => `${k}: ${v.join("|")}`).join("; ")}`);
						if (!initSettled) {
							initSettled = true;
							resolveInit(sources);
						}
					} else {
						const msg = errorMessage || "Unknown error";
						console.error(`[${scriptInfo.name}]Init failed: ${JSON.stringify(info)}\nError: ${msg}`);
						if (!options.silent) app.showMessage(t("error.initScriptsFailed", { message: msg }), { type: "error" });
						if (!initSettled) {
							initSettled = true;
							rejectInit(new Error(msg));
						}
					}
				},
				async showUpdateAlert(log, url) {
					if (!options.silent) app.showMessage(t("isolate.updateAvailable", {
						name: scriptInfo.name || scriptInfo.fileName,
						log: typeof log === "string" ? log : JSON.stringify(log)
					}), { type: "info" });
					console.log(`Update available:\n${log}${url ? `\nUpdate URL: ${url}` : ""}`);
				}
			},
			sendMessage(data) {
				isolate.sendMessage(data);
			},
			isSendErrorStack: true,
			timeout: options.timeoutMs ?? 0
		});
		const isolate = await createIsolateContext((data) => {
			msg2call.message(data);
		});
		await isolate.runFile(`${EXTENSION.extensionDir}/resources/isolate-preload.js`);
		let destroyed = false;
		return {
			runScript: async (code) => isolate.run(code),
			destroy: async () => {
				if (destroyed) return;
				destroyed = true;
				if (!initSettled) {
					initSettled = true;
					rejectInit(/* @__PURE__ */ new Error("Isolate destroyed before init"));
				}
				msg2call.destroy();
				await isolate.destroy().catch(() => {});
			},
			waitForInit: (timeoutMs = INIT_WAIT_TIMEOUT_MS) => {
				if (sources) return Promise.resolve(sources);
				return withTimeout$1(initPromise, timeoutMs, `Init timeout (${timeoutMs}ms)`);
			},
			remote: msg2call.remote,
			get sources() {
				return sources;
			}
		};
	};
	var toLXMusicInfo = (minfo) => {
		const oInfo = {
			name: minfo.name,
			singer: minfo.singer,
			source: minfo.meta.source,
			songmid: minfo.meta.musicId,
			interval: minfo.interval,
			albumName: minfo.meta.albumName,
			typeUrl: {}
		};
		oInfo.albumId = minfo.meta.albumId;
		oInfo.types = Object.fromEntries(Object.entries(minfo.meta.qualitys ?? {}).map(([key, { sizeStr, ...val }]) => [key, sizeStr == null ? val : {
			...val,
			size: sizeStr
		}]));
		switch (minfo.meta.source) {
			case "kg":
				oInfo.hash = minfo.meta.hash;
				break;
			case "tx":
				oInfo.strMediaMid = minfo.meta.strMediaMid;
				oInfo.albumMid = minfo.meta.albumMid;
				oInfo.songId = minfo.meta.songId;
				break;
			case "mg":
				oInfo.copyrightId = minfo.meta.copyrightId;
				oInfo.lrcUrl = minfo.meta.lrcUrl;
				oInfo.mrcUrl = minfo.meta.mrcUrl;
				oInfo.trcUrl = minfo.meta.trcUrl;
		}
		return oInfo;
	};
	var scripts = [];
	var orderedEnabledIds = [];
	var scriptInfoRegistry = /* @__PURE__ */ new Map();
	var rotationEnabled = false;
	var globalSourceLogout = false;
	var setRuntimePoolState = (opts) => {
		orderedEnabledIds = [...opts.enabledIds];
		scriptInfoRegistry = new Map(opts.infos.map((i) => [i.id, i]));
		rotationEnabled = opts.rotation;
		globalSourceLogout = opts.enabledSourceLogout;
	};
	var evictLruIfNeeded = async (maxSlots = 4) => {
		while (scripts.length >= maxSlots) {
			let oldestIdx = 0;
			for (let i = 1; i < scripts.length; i++) if (scripts[i].lastUsedAt < scripts[oldestIdx].lastUsedAt) oldestIdx = i;
			const victim = scripts[oldestIdx];
			if (!victim) break;
			await victim.destroy().catch(() => {});
		}
	};
	var runScript = async (id, scriptInfo, script, enabledSourceLogout, options) => {
		const existing = scripts.find((s) => s.id === id);
		if (existing) await existing.destroy().catch(() => {});
		await evictLruIfNeeded(4);
		const isolate = await createIsolate(scriptInfo, { silent: options?.silent });
		try {
			await isolate.remote.setEnabledSourceLogout(enabledSourceLogout);
			await isolate.remote.setupEnv(scriptInfo, script);
			await isolate.runScript(script);
			if (options?.waitInit) await isolate.waitForInit(INIT_WAIT_TIMEOUT_MS);
		} catch (error) {
			await isolate.destroy().catch(() => {});
			throw error;
		}
		const entry = {
			id,
			info: scriptInfo,
			lastUsedAt: Date.now(),
			destroy: async () => {
				const idx = scripts.findIndex((s) => s.id === id);
				if (idx !== -1) scripts.splice(idx, 1);
				await isolate.destroy();
			},
			getMusicUrl: async (musicInfo, type) => {
				entry.lastUsedAt = Date.now();
				return withTimeout$1(isolate.remote.getMusicUrl(toLXMusicInfo(musicInfo), type), CALL_MUSIC_URL_TIMEOUT_MS, `getMusicUrl timeout (${CALL_MUSIC_URL_TIMEOUT_MS}ms)`);
			},
			setEnabledSourceLogout: async (enabled) => {
				await isolate.remote.setEnabledSourceLogout(enabled);
			},
			waitForInit: (timeoutMs) => isolate.waitForInit(timeoutMs),
			get sources() {
				return isolate.sources;
			}
		};
		scripts.push(entry);
		return entry;
	};
	var types = [
		"128k",
		"192k",
		"320k",
		"wav",
		"flac",
		"flac24bit",
		"dolby",
		"master"
	];
	var pickSupportedQuality = (sources, platform, requestedType) => {
		const supported = sources?.[platform];
		if (!supported?.length) return null;
		if (supported.includes(requestedType)) return requestedType;
		let idx = types.indexOf(requestedType) - 1;
		while (idx >= 0) {
			if (supported.includes(types[idx])) return types[idx];
			idx -= 1;
		}
		return supported[0] ?? null;
	};
	var ensureScriptLoadedForRotation = async (id) => {
		const resident = scripts.find((s) => s.id === id);
		if (resident) {
			resident.lastUsedAt = Date.now();
			if (!resident.sources) await resident.waitForInit(4e3).catch(() => {});
			return resident;
		}
		if (!rotationEnabled) return null;
		const info = scriptInfoRegistry.get(id);
		if (!info || info.upstreamRemoved) return null;
		try {
			return await runScript(id, info, await getScript(id), globalSourceLogout, {
				silent: true,
				waitInit: true
			});
		} catch (error) {
			console.error(`[rotation] Failed to load "${info.name || id}": ${error.message}`);
			return null;
		}
	};
	var getMusicUrl = async (musicInfo, type, excludeIds = []) => {
		const platform = musicInfo.meta.source;
		const candidateIds = orderedEnabledIds.length ? orderedEnabledIds : scripts.map((s) => s.id);
		const tried = new Set(excludeIds);
		for (const id of candidateIds) {
			if (tried.has(id)) continue;
			tried.add(id);
			const targetScript = await ensureScriptLoadedForRotation(id);
			if (!targetScript) continue;
			const targetType = pickSupportedQuality(targetScript.sources, platform, type);
			if (!targetType) continue;
			try {
				return await verifyUrl(await targetScript.getMusicUrl(musicInfo, targetType));
			} catch (error) {
				console.error(`[${targetScript.info.name || targetScript.info.fileName} - ${musicInfo.name}(${platform}, type: ${targetType})] ${error.message}`);
			}
		}
		throw new Error("No script found to handle this request");
	};
	var updateEnabledSourceLogout = async (enabled) => {
		globalSourceLogout = enabled;
		for (const script of scripts) await script.setEnabledSourceLogout(enabled);
	};
	/**
	* 释放所有超出预留槽位的常驻沙箱，确保后台单槽测活不会触碰宿主 5-Isolate 上限
	*/
	var ensureProbeSlotAvailable = async () => {
		if (scripts.length >= 5) await evictLruIfNeeded(4);
	};
	var reloadRunningScriptsByIds = async (ids) => {
		for (const id of ids) {
			const existing = scripts.find((s) => s.id === id);
			if (!existing) continue;
			const info = scriptInfoRegistry.get(id);
			if (!info) {
				await existing.destroy().catch(() => {});
				continue;
			}
			try {
				await runScript(id, info, await getScript(id), globalSourceLogout, { silent: true });
			} catch (error) {
				console.error(`[reload] Failed to reload "${info.name || id}": ${error.message}`);
			}
		}
	};
	//#endregion
	//#region src/main/health/samples.ts
	/**
	* 内置五平台稳定测试曲目样本，用于 Isolate 沙箱真实取链探测（L2 测活）。
	* 优先选用长期稳定、高流行度的经典曲目元数据。
	*/
	var PROBE_PLATFORM_ORDER = [
		"wy",
		"tx",
		"kw",
		"kg",
		"mg"
	];
	var now = Date.now();
	var PROBE_MUSIC_SAMPLES = {
		wy: {
			id: "wy_186016",
			name: "晴天",
			singer: "周杰伦",
			interval: "04:29",
			isLocal: false,
			meta: {
				source: "wy",
				musicId: "186016",
				albumName: "叶惠美",
				albumId: "18905",
				qualitys: {
					"128k": { sizeStr: "4.11MB" },
					"320k": { sizeStr: "10.28MB" }
				},
				createTime: now,
				updateTime: now,
				posTime: now
			}
		},
		tx: {
			id: "tx_0039MnYb0qxYhV",
			name: "晴天",
			singer: "周杰伦",
			interval: "04:29",
			isLocal: false,
			meta: {
				source: "tx",
				musicId: "0039MnYb0qxYhV",
				strMediaMid: "0039MnYb0qxYhV",
				songId: 97773,
				albumName: "叶惠美",
				albumMid: "000MkMni19ClKG",
				qualitys: {
					"128k": { sizeStr: "4.11MB" },
					"320k": { sizeStr: "10.28MB" }
				},
				createTime: now,
				updateTime: now,
				posTime: now
			}
		},
		kw: {
			id: "kw_228908",
			name: "晴天",
			singer: "周杰伦",
			interval: "04:29",
			isLocal: false,
			meta: {
				source: "kw",
				musicId: "228908",
				albumName: "叶惠美",
				qualitys: {
					"128k": { sizeStr: "4.11MB" },
					"320k": { sizeStr: "10.28MB" }
				},
				createTime: now,
				updateTime: now,
				posTime: now
			}
		},
		kg: {
			id: "kg_57b83eaf673d77ee21009cbd8fd05bd6",
			name: "晴天",
			singer: "周杰伦",
			interval: "04:29",
			isLocal: false,
			meta: {
				source: "kg",
				musicId: "57b83eaf673d77ee21009cbd8fd05bd6",
				hash: "57B83EAF673D77EE21009CBD8FD05BD6",
				albumName: "叶惠美",
				qualitys: {
					"128k": { sizeStr: "4.11MB" },
					"320k": { sizeStr: "10.28MB" }
				},
				createTime: now,
				updateTime: now,
				posTime: now
			}
		},
		mg: {
			id: "mg_60054701923",
			name: "晴天",
			singer: "周杰伦",
			interval: "04:29",
			isLocal: false,
			meta: {
				source: "mg",
				musicId: "60054701923",
				copyrightId: "60054701923",
				albumName: "叶惠美",
				qualitys: {
					"128k": { sizeStr: "4.11MB" },
					"320k": { sizeStr: "10.28MB" }
				},
				createTime: now,
				updateTime: now,
				posTime: now
			}
		}
	};
	//#endregion
	//#region src/main/health/checker.ts
	var INIT_TIMEOUT_MS = 8e3;
	var MUSIC_URL_TIMEOUT_MS = 8e3;
	var withTimeout = async (promise, ms, msg) => {
		let timer = null;
		try {
			return await Promise.race([promise, new Promise((_resolve, reject) => {
				timer = setTimeout(() => reject(new Error(msg)), ms);
			})]);
		} finally {
			if (timer) clearTimeout(timer);
		}
	};
	var probeSingleScript = async (scriptInfo, mode) => {
		await ensureProbeSlotAvailable();
		let code;
		try {
			code = await getScript(scriptInfo.id);
		} catch (error) {
			return {
				id: scriptInfo.id,
				name: scriptInfo.name || scriptInfo.fileName,
				status: "dead",
				detail: `读取脚本失败: ${error.message}`,
				supportedSources: [],
				workingSources: []
			};
		}
		const startTime = Date.now();
		let isolate = null;
		try {
			isolate = await createIsolate(scriptInfo, {
				silent: true,
				timeoutMs: MUSIC_URL_TIMEOUT_MS
			});
			await isolate.remote.setEnabledSourceLogout(false);
			await isolate.remote.setupEnv(scriptInfo, code);
			await isolate.runScript(code);
			const sources = await isolate.waitForInit(INIT_TIMEOUT_MS);
			const initLatency = Date.now() - startTime;
			const supportedSources = PROBE_PLATFORM_ORDER.filter((p) => Array.isArray(sources[p]) && sources[p].length > 0);
			if (!supportedSources.length) return {
				id: scriptInfo.id,
				name: scriptInfo.name || scriptInfo.fileName,
				status: "dead",
				detail: "未声明可用音乐平台",
				supportedSources: [],
				workingSources: []
			};
			if (mode === "init_only") return {
				id: scriptInfo.id,
				name: scriptInfo.name || scriptInfo.fileName,
				status: "ok",
				detail: `初始化通过(${supportedSources.join("/")})`,
				latencyMs: initLatency,
				supportedSources,
				workingSources: [...supportedSources]
			};
			const workingSources = [];
			let bestLatency;
			const failReasons = [];
			for (const platform of supportedSources) {
				const qualities = sources[platform];
				const targetQuality = qualities.includes("128k") ? "128k" : qualities[0];
				const sample = PROBE_MUSIC_SAMPLES[platform];
				const t0 = Date.now();
				try {
					const url = await withTimeout(isolate.remote.getMusicUrl(toLXMusicInfo(sample), targetQuality), MUSIC_URL_TIMEOUT_MS, `${platform} 取链超时`);
					if (!url || typeof url !== "string" || !/^https?:\/\//i.test(url)) throw new Error("返回无效链接");
					await withTimeout(verifyUrl(url, { timeout: 6e3 }), 7e3, `${platform} 音频流校验超时`);
					const elapsed = Date.now() - t0;
					workingSources.push(platform);
					if (bestLatency == null || elapsed < bestLatency) bestLatency = elapsed;
					if (mode === "fast_probe") break;
				} catch (error) {
					failReasons.push(`${platform}:${error.message}`);
				}
			}
			if (workingSources.length > 0) return {
				id: scriptInfo.id,
				name: scriptInfo.name || scriptInfo.fileName,
				status: "ok",
				detail: `${workingSources.join("/")} 可用`,
				latencyMs: bestLatency,
				supportedSources,
				workingSources
			};
			console.warn(`[health:${scriptInfo.name}] Init ok but probe failed: ${failReasons.join("; ")}`);
			return {
				id: scriptInfo.id,
				name: scriptInfo.name || scriptInfo.fileName,
				status: "partial",
				detail: "仅初始化·取链失败",
				supportedSources,
				workingSources: []
			};
		} catch (error) {
			const msg = error.message || "初始化失败";
			const shortMsg = msg.length > 26 ? `${msg.slice(0, 26)}...` : msg;
			return {
				id: scriptInfo.id,
				name: scriptInfo.name || scriptInfo.fileName,
				status: "dead",
				detail: shortMsg,
				supportedSources: [],
				workingSources: []
			};
		} finally {
			if (isolate) await isolate.destroy().catch(() => {});
		}
	};
	var checkingInProgress = false;
	var checkAllSourcesHealth = async (options) => {
		if (checkingInProgress) throw new Error("正在检测中，请稍候...");
		checkingInProgress = true;
		const startedAt = Date.now();
		try {
			const [configuredMode] = await configuration.getConfigs(["healthCheckMode"]);
			const mode = options?.mode || configuredMode || "fast_probe";
			const infos = await getImportedScripts();
			const targetSet = options?.targetIds ? new Set(options.targetIds) : null;
			const targets = infos.filter((info) => !info.upstreamRemoved && (!targetSet || targetSet.has(info.id)));
			const results = [];
			const resultMap = /* @__PURE__ */ new Map();
			for (const info of targets) {
				const probe = await probeSingleScript(info, mode);
				results.push(probe);
				resultMap.set(info.id, probe);
			}
			const latestInfos = await getImportedScripts();
			const nowTs = Date.now();
			await saveImportedScripts(latestInfos.map((info) => {
				const r = resultMap.get(info.id);
				if (!r) return info;
				const next = {
					...info,
					healthStatus: r.status,
					healthDetail: r.detail,
					healthLatencyMs: r.latencyMs,
					supportedSources: r.supportedSources,
					workingSources: r.workingSources,
					lastCheckedAt: nowTs
				};
				next.fileDesc = formatScriptDesc(next);
				return next;
			}));
			const okCount = results.filter((r) => r.status === "ok").length;
			const partialCount = results.filter((r) => r.status === "partial").length;
			const deadCount = results.filter((r) => r.status === "dead").length;
			return {
				mode,
				total: results.length,
				okCount,
				partialCount,
				deadCount,
				durationMs: Date.now() - startedAt,
				results
			};
		} finally {
			checkingInProgress = false;
		}
	};
	/**
	* 筛选出所有健康可用的音源并按延迟从低到高排序，按槽位策略返回建议启用的 ID 列表
	*/
	var selectBestValidSourceIds = (infos, maxCount) => {
		const valid = infos.filter((info) => !info.upstreamRemoved && info.healthStatus === "ok").sort((a, b) => {
			return (a.healthLatencyMs ?? Number.MAX_SAFE_INTEGER) - (b.healthLatencyMs ?? Number.MAX_SAFE_INTEGER);
		});
		return (maxCount != null ? valid.slice(0, maxCount) : valid).map((i) => i.id);
	};
	//#endregion
	//#region src/main/parser/sourceParser.ts
	var BUILTIN_GITHUB_MIRRORS = [
		"https://gh-proxy.org/",
		"https://gh.llkk.cc/",
		"https://github.moeyy.xyz/",
		"https://ghproxy.cn/",
		"https://gh.api.99988866.xyz/",
		"https://ghp.ci/",
		"https://ghproxy.net/",
		"https://mirror.ghproxy.com/"
	];
	var NOISE_URL_PATTERNS = [
		/\/(jquery|bootstrap|nprogress|tocbot|typed|popper|lodash|axios|moment|dayjs|echarts|mermaid|katex|mathjax|prism|highlight|fancybox|waline|twikoo|valine|giscus|utterances|disqus|lazysizes|swiper|clipboard|sweetalert|vue|react|angular|polyfill|runtime|vendor|chunk)[^/]*\.js$/i,
		/^https?:\/\/(cdn\.js|lib\.baomitu\.com|cdn\.bootcdn\.net|unpkg\.com|cdnjs\.cloudflare\.com|ajax\.googleapis\.com|hm\.baidu\.com|www\.googletagmanager\.com|static\.cloudflareinsights\.com)\b/i,
		/\/(min|bundle|umd|esm|cjs)\.js$/i,
		/\.min\.js$/i
	];
	var MIRROR_HOST_HINT_RXP = /^https?:\/\/[a-z0-9.-]*(gh-?proxy|ghp|gh\.llkk|moeyy|gh\.api|mirror\.gh|github\.site|gitproxy)[a-z0-9.-]*(\/[^/\s?#]*)*\/?$/i;
	var parseHttpUrl = (raw) => {
		const m = /^(https?):\/\/([^/?#\s]+)(\/[^?#\s]*)?(?:\?[^#\s]*)?(?:#[^\s]*)?$/i.exec(raw.trim());
		if (!m) return null;
		const protocol = `${m[1].toLowerCase()}:`;
		const hostPort = m[2];
		if (!hostPort || hostPort.includes("@")) return null;
		const hostname = hostPort.replace(/:\d+$/, "").toLowerCase();
		if (!hostname || !/^[a-z0-9.-]+$/i.test(hostname)) return null;
		const pathname = m[3] || "/";
		return {
			protocol,
			hostname,
			origin: `${protocol}//${hostPort}`,
			pathname
		};
	};
	var normalizeMirrorPrefix = (raw) => {
		const trimmed = raw.trim();
		if (!trimmed) return null;
		const parsed = parseHttpUrl(/^https?:\/\//i.test(trimmed) ? trimmed : `https://${trimmed}`);
		if (!parsed) return null;
		let base = `${parsed.origin}${parsed.pathname}`;
		if (!base.endsWith("/")) base += "/";
		return base;
	};
	var buildMirrorUrl = (mirrorPrefix, rawUrl) => {
		const normalizedPrefix = normalizeMirrorPrefix(mirrorPrefix);
		if (!normalizedPrefix) return rawUrl;
		if (normalizedPrefix.includes("gh-proxy.org/")) return `${normalizedPrefix}${rawUrl.replace(/^https?:\/\//i, "")}`;
		return `${normalizedPrefix}${rawUrl}`;
	};
	var decodeHtmlEntities = (text) => text.replace(/&amp;/gi, "&").replace(/&lt;/gi, "<").replace(/&gt;/gi, ">").replace(/&quot;/gi, "\"").replace(/&#39;/gi, "'").replace(/&nbsp;/gi, " ");
	var cleanUrlToken = (raw) => {
		let u = decodeHtmlEntities(raw.trim());
		u = u.replace(/^[("'\[<]+/, "").replace(/[)"'\]>,.;:!?]+$/, "");
		return u;
	};
	var inferNameFromPath = (pathParts) => {
		const clean = pathParts.filter(Boolean);
		if (!clean.length) return "unknown";
		const base = clean[clean.length - 1].replace(/\.js$/i, "");
		if (/^(latest|index|main|source|music|api)$/i.test(base) && clean.length >= 2) return clean[clean.length - 2];
		return base;
	};
	var parseRawGitHubPath = (owner, repo, branch, filePath) => {
		const cleanPath = filePath.replace(/^\/+/, "");
		const rawUrl = `https://raw.githubusercontent.com/${owner}/${repo}/${branch}/${cleanPath}`;
		const parts = cleanPath.split("/").filter(Boolean);
		const fileName = parts[parts.length - 1] || "source.js";
		return {
			rawUrl,
			canonicalKey: `gh:${owner.toLowerCase()}/${repo.toLowerCase()}/${branch}/${cleanPath.toLowerCase()}`,
			fileName,
			inferredName: inferNameFromPath(parts)
		};
	};
	var isNoiseJsUrl = (url) => {
		const clean = url.split("?")[0].split("#")[0];
		return NOISE_URL_PATTERNS.some((rxp) => rxp.test(clean));
	};
	var classifySourceUrl = (input, extraMirrors = []) => {
		const url = cleanUrlToken(input);
		if (!/^https?:\/\//i.test(url)) return null;
		const cleanNoQuery = url.split("?")[0].split("#")[0];
		if (!cleanNoQuery.toLowerCase().endsWith(".js")) return null;
		if (isNoiseJsUrl(cleanNoQuery)) return null;
		const rawMatch = /^https?:\/\/raw\.githubusercontent\.com\/([^/]+)\/([^/]+)\/([^/]+)\/(.+\.js)$/i.exec(cleanNoQuery);
		if (rawMatch) return {
			originalUrl: cleanNoQuery,
			kind: "github_raw",
			...parseRawGitHubPath(rawMatch[1], rawMatch[2], rawMatch[3], rawMatch[4])
		};
		const ghBlobMatch = /^https?:\/\/github\.com\/([^/]+)\/([^/]+)\/(?:raw|blob)\/([^/]+)\/(.+\.js)$/i.exec(cleanNoQuery);
		if (ghBlobMatch) {
			const parsed = parseRawGitHubPath(ghBlobMatch[1], ghBlobMatch[2], ghBlobMatch[3], ghBlobMatch[4]);
			return {
				originalUrl: parsed.rawUrl,
				kind: "github_raw",
				...parsed
			};
		}
		const jsdMatch = /^https?:\/\/(?:cdn|fastly|gcore|testingcf)\.jsdelivr\.net\/gh\/([^/]+)\/([^/@]+)(?:@([^/]+))?\/(.+\.js)$/i.exec(cleanNoQuery);
		if (jsdMatch) {
			const branch = jsdMatch[3] || "main";
			return {
				originalUrl: cleanNoQuery,
				kind: "github_mirror",
				...parseRawGitHubPath(jsdMatch[1], jsdMatch[2], branch, jsdMatch[4])
			};
		}
		const proxyRawMatch = /^(https?:\/\/[^/]+(?:\/[^/]+)*?\/)(?:https?:\/\/)?raw\.githubusercontent\.com\/([^/]+)\/([^/]+)\/([^/]+)\/(.+\.js)$/i.exec(cleanNoQuery);
		if (proxyRawMatch) return {
			originalUrl: cleanNoQuery,
			kind: "github_mirror",
			mirrorPrefix: normalizeMirrorPrefix(proxyRawMatch[1]) ?? void 0,
			...parseRawGitHubPath(proxyRawMatch[2], proxyRawMatch[3], proxyRawMatch[4], proxyRawMatch[5])
		};
		const proxyBlobMatch = /^(https?:\/\/[^/]+(?:\/[^/]+)*?\/)(?:https?:\/\/)?github\.com\/([^/]+)\/([^/]+)\/(?:raw|blob)\/([^/]+)\/(.+\.js)$/i.exec(cleanNoQuery);
		if (proxyBlobMatch) return {
			originalUrl: cleanNoQuery,
			kind: "github_mirror",
			mirrorPrefix: normalizeMirrorPrefix(proxyBlobMatch[1]) ?? void 0,
			...parseRawGitHubPath(proxyBlobMatch[2], proxyBlobMatch[3], proxyBlobMatch[4], proxyBlobMatch[5])
		};
		const knownMirrors = [...BUILTIN_GITHUB_MIRRORS, ...extraMirrors].map((m) => normalizeMirrorPrefix(m)).filter((m) => Boolean(m));
		for (const prefix of knownMirrors) if (cleanNoQuery.toLowerCase().startsWith(prefix.toLowerCase())) {
			const rest = cleanNoQuery.slice(prefix.length);
			const innerClassified = classifySourceUrl(/^https?:\/\//i.test(rest) ? rest : `https://${rest}`, []);
			if (innerClassified && innerClassified.rawUrl) return {
				...innerClassified,
				originalUrl: cleanNoQuery,
				kind: "github_mirror",
				mirrorPrefix: prefix
			};
		}
		const parsedUrl = parseHttpUrl(url);
		if (!parsedUrl) return null;
		const parts = parsedUrl.pathname.split("/").filter(Boolean);
		const fileName = parts[parts.length - 1] || "source.js";
		return {
			originalUrl: url,
			kind: "direct",
			canonicalKey: `url:${parsedUrl.origin.toLowerCase()}${parsedUrl.pathname.toLowerCase()}`,
			fileName,
			inferredName: inferNameFromPath(parts)
		};
	};
	var extractMirrorsFromDocument = (content) => {
		const mirrors = /* @__PURE__ */ new Set();
		const text = decodeHtmlEntities(content);
		const urlRxp = /https?:\/\/[^\s"'<>()[\]`]+/gi;
		let match;
		while ((match = urlRxp.exec(text)) !== null) {
			const token = cleanUrlToken(match[0]);
			const proxyRaw = /^(https?:\/\/[^/]+(?:\/[^/]+)*?\/)(?:https?:\/\/)?(?:raw\.githubusercontent\.com|github\.com)\//i.exec(token);
			if (proxyRaw) {
				const normalized = normalizeMirrorPrefix(proxyRaw[1]);
				if (normalized) mirrors.add(normalized);
				continue;
			}
			if (MIRROR_HOST_HINT_RXP.test(token)) {
				const normalized = normalizeMirrorPrefix(token);
				if (normalized) mirrors.add(normalized);
			}
		}
		return Array.from(mirrors);
	};
	var resolveSubscriptionFetchPlan = (rawInput) => {
		const inputUrl = rawInput.trim();
		const parsed = parseHttpUrl(inputUrl);
		if (!parsed) throw new Error(`Invalid or unsupported HTTP URL: ${inputUrl}`);
		const host = parsed.hostname;
		const pathParts = parsed.pathname.split("/").filter(Boolean);
		if (host === "github.com" && pathParts.length >= 2) {
			const owner = pathParts[0];
			const repo = pathParts[1].replace(/\.git$/i, "");
			if ((pathParts[2] === "blob" || pathParts[2] === "raw") && pathParts.length >= 5) {
				const branch = pathParts[3];
				const filePath = pathParts.slice(4).join("/");
				return {
					inputUrl,
					kind: "github_file",
					candidateDocUrls: [`https://raw.githubusercontent.com/${owner}/${repo}/${branch}/${filePath}`],
					githubRepo: {
						owner,
						repo,
						branch,
						subPath: filePath
					},
					defaultName: `${owner}/${repo}`
				};
			}
			let branch;
			let subPath = "";
			if (pathParts[2] === "tree" && pathParts.length >= 4) {
				branch = pathParts[3];
				subPath = pathParts.slice(4).join("/");
			}
			const branches = branch ? [branch] : ["main", "master"];
			const readmeRel = subPath ? `${subPath}/README.md` : "README.md";
			return {
				inputUrl,
				kind: "github_repo",
				candidateDocUrls: branches.map((b) => `https://raw.githubusercontent.com/${owner}/${repo}/${b}/${readmeRel}`),
				githubRepo: {
					owner,
					repo,
					branch,
					subPath: subPath || void 0
				},
				defaultName: `${owner}/${repo}`
			};
		}
		const slug = pathParts[pathParts.length - 1] || parsed.hostname;
		return {
			inputUrl,
			kind: "webpage",
			candidateDocUrls: [inputUrl],
			defaultName: `${parsed.hostname}/${slug}`.replace(/\/+$/, "")
		};
	};
	var stripHtmlBoilerplate = (html) => {
		const titleMatch = /<title[^>]*>([\s\S]*?)<\/title>/i.exec(html);
		const title = titleMatch ? decodeHtmlEntities(titleMatch[1]).replace(/\s+/g, " ").trim() : void 0;
		let cleaned = html.replace(/<!--[\s\S]*?-->/g, "\n").replace(/<script\b[^>]*>[\s\S]*?<\/script>/gi, "\n").replace(/<style\b[^>]*>[\s\S]*?<\/style>/gi, "\n").replace(/<noscript\b[^>]*>[\s\S]*?<\/noscript>/gi, "\n");
		cleaned = cleaned.replace(/<h([1-4])\b[^>]*>([\s\S]*?)<\/h\1>/gi, (_m, level, inner) => {
			const plain = decodeHtmlEntities(inner.replace(/<[^>]+>/g, " ")).replace(/\s+/g, " ").trim();
			return `\n${"#".repeat(Number(level))} ${plain}\n`;
		});
		cleaned = cleaned.replace(/<br\s*\/?>/gi, "\n").replace(/<\/(?:p|div|li|tr|td|pre|code|figure|section|article|blockquote)>/gi, "\n").replace(/<a\b[^>]*href=["']([^"']+)["'][^>]*>/gi, "\n$1\n").replace(/<[^>]+>/g, " ");
		return {
			text: decodeHtmlEntities(cleaned),
			title
		};
	};
	var tryParseJsonSources = (content, extraMirrors) => {
		const trimmed = content.trim();
		if (!trimmed.startsWith("{") && !trimmed.startsWith("[")) return null;
		let json;
		try {
			json = JSON.parse(trimmed);
		} catch {
			return null;
		}
		const candidateUrls = [];
		const collect = (node, fallbackName) => {
			if (typeof node === "string") {
				candidateUrls.push({
					url: node,
					hintName: fallbackName
				});
				return;
			}
			if (Array.isArray(node)) {
				for (const item of node) collect(item, fallbackName);
				return;
			}
			if (node && typeof node === "object") {
				const obj = node;
				const name = typeof obj.name === "string" ? obj.name : fallbackName;
				for (const key of [
					"url",
					"rawUrl",
					"mirrorUrl",
					"src",
					"link",
					"scriptUrl"
				]) if (typeof obj[key] === "string") candidateUrls.push({
					url: obj[key],
					hintName: name
				});
				for (const key of [
					"mirrorUrls",
					"urls",
					"sources",
					"plugins",
					"items",
					"list",
					"data"
				]) if (obj[key] != null) collect(obj[key], name);
			}
		};
		collect(json);
		const discoveredMirrors = extractMirrorsFromDocument(content);
		const grouped = groupCandidateUrls(candidateUrls, Array.from(/* @__PURE__ */ new Set([...discoveredMirrors, ...extraMirrors])));
		if (!grouped.length) return null;
		return {
			sources: grouped,
			discoveredMirrors
		};
	};
	var groupCandidateUrls = (candidates, allMirrors) => {
		const map = /* @__PURE__ */ new Map();
		for (const item of candidates) {
			const classified = classifySourceUrl(item.url, allMirrors);
			if (!classified) continue;
			let group = map.get(classified.canonicalKey);
			if (!group) {
				const rawHint = (item.hintName || "").trim();
				const usableHint = rawHint && rawHint.length <= 40 && !/其他加速|加速站点|在线导入|数据源|项目地址|更新日志|说明|使用/.test(rawHint) ? rawHint : classified.inferredName;
				group = {
					canonicalKey: classified.canonicalKey,
					hintName: usableHint,
					fileName: classified.fileName,
					rawUrl: classified.rawUrl,
					mirrorUrls: [],
					directUrl: classified.kind === "direct" ? classified.originalUrl : void 0,
					isGitHub: classified.kind !== "direct"
				};
				map.set(classified.canonicalKey, group);
			}
			if (classified.rawUrl && !group.rawUrl) {
				group.rawUrl = classified.rawUrl;
				group.isGitHub = true;
			}
			if (classified.kind === "github_mirror") {
				if (!group.mirrorUrls.includes(classified.originalUrl)) group.mirrorUrls.push(classified.originalUrl);
			}
		}
		return Array.from(map.values());
	};
	var parseSourcesFromContent = (content, _pageUrl, extraMirrors = []) => {
		const jsonResult = tryParseJsonSources(content, extraMirrors);
		if (jsonResult) return jsonResult;
		const looksLikeHtml = /<(?:!doctype|html|head|body|h[1-6]|pre|code|figure|div|article)\b/i.test(content);
		let text = content;
		let title;
		if (looksLikeHtml) {
			const stripped = stripHtmlBoilerplate(content);
			text = stripped.text;
			title = stripped.title;
		} else {
			const mdTitle = /^#\s+(.+)$/m.exec(content);
			if (mdTitle) title = mdTitle[1].trim();
		}
		const discoveredMirrors = extractMirrorsFromDocument(text);
		const allMirrors = Array.from(/* @__PURE__ */ new Set([...discoveredMirrors, ...extraMirrors]));
		const lines = text.split(/\r?\n/);
		let currentHeading = "";
		const candidates = [];
		const urlRxp = /https?:\/\/[^\s"'<>()[\]`]+/gi;
		for (const line of lines) {
			const headingMatch = /^\s*#{1,4}\s+(.+)$/.exec(line);
			if (headingMatch) {
				currentHeading = headingMatch[1].replace(/[#*`]/g, "").trim();
				continue;
			}
			let match;
			urlRxp.lastIndex = 0;
			while ((match = urlRxp.exec(line)) !== null) {
				const token = cleanUrlToken(match[0]);
				if (token.split("?")[0].toLowerCase().endsWith(".js")) candidates.push({
					url: token,
					hintName: currentHeading
				});
			}
		}
		return {
			sources: groupCandidateUrls(candidates, allMirrors),
			discoveredMirrors,
			title
		};
	};
	var parseSourcesFromGitHubTree = (owner, repo, branch, treePaths, extraMirrors = []) => {
		const candidates = [];
		const filtered = treePaths.filter((p) => {
			const lower = p.toLowerCase();
			if (!lower.endsWith(".js")) return false;
			if (lower.startsWith(".") || lower.includes("/.")) return false;
			if (lower.startsWith("archive/") || lower.includes("/archive/")) return false;
			if (lower.includes("node_modules/") || lower.includes("dist/") || /(?:^|\/)(?:tests?|__tests__|spec)\//.test(lower)) return false;
			return true;
		});
		const dirsWithLatest = /* @__PURE__ */ new Set();
		for (const p of filtered) {
			const idx = p.lastIndexOf("/");
			const dir = idx === -1 ? "" : p.slice(0, idx);
			if ((idx === -1 ? p : p.slice(idx + 1)).toLowerCase() === "latest.js") dirsWithLatest.add(dir);
		}
		for (const p of filtered) {
			const idx = p.lastIndexOf("/");
			const dir = idx === -1 ? "" : p.slice(0, idx);
			const file = idx === -1 ? p : p.slice(idx + 1);
			if (dirsWithLatest.has(dir) && file.toLowerCase() !== "latest.js") continue;
			const rawUrl = `https://raw.githubusercontent.com/${owner}/${repo}/${branch}/${p}`;
			candidates.push({ url: rawUrl });
		}
		return groupCandidateUrls(candidates, extraMirrors);
	};
	//#endregion
	//#region src/main/subscription/downloader.ts
	var DEFAULT_TIMEOUT_MS = 12e3;
	var MAX_DERIVED_MIRRORS = 4;
	var buildMirrorCandidatesForRaw = (rawUrl, parsedMirrorUrls, customMirrorPrefix, extraMirrors = []) => {
		const seen = /* @__PURE__ */ new Set();
		const list = [];
		const push = (url) => {
			const clean = url.trim();
			if (!clean || seen.has(clean)) return;
			seen.add(clean);
			list.push({
				url: clean,
				urlType: "mirror"
			});
		};
		if (customMirrorPrefix) {
			const normalized = normalizeMirrorPrefix(customMirrorPrefix);
			if (normalized) push(buildMirrorUrl(normalized, rawUrl));
		}
		for (const mUrl of parsedMirrorUrls) push(mUrl);
		const fallbackPrefixes = Array.from(new Set([...extraMirrors, ...BUILTIN_GITHUB_MIRRORS].map((p) => normalizeMirrorPrefix(p)).filter((p) => Boolean(p))));
		let derivedCount = 0;
		for (const prefix of fallbackPrefixes) {
			if (derivedCount >= MAX_DERIVED_MIRRORS) break;
			const derived = buildMirrorUrl(prefix, rawUrl);
			if (!seen.has(derived)) {
				push(derived);
				derivedCount += 1;
			}
		}
		return list;
	};
	var buildCandidateUrls = (group, options) => {
		if (!group.isGitHub && group.directUrl) return [{
			url: group.directUrl,
			urlType: "direct"
		}];
		const rawEntries = group.rawUrl ? [{
			url: group.rawUrl,
			urlType: "github"
		}] : [];
		const mirrorEntries = group.rawUrl ? buildMirrorCandidatesForRaw(group.rawUrl, group.mirrorUrls, options.customMirrorPrefix, options.extraMirrors) : group.mirrorUrls.map((url) => ({
			url,
			urlType: "mirror"
		}));
		switch (options.strategy) {
			case "github_only": return rawEntries;
			case "mirror_only": return mirrorEntries;
			case "github_first": return [...rawEntries, ...mirrorEntries];
			default: return [...mirrorEntries, ...rawEntries];
		}
	};
	var fetchTextWithFallback = async (candidates, fetcher, timeoutMs = DEFAULT_TIMEOUT_MS, validator) => {
		if (!candidates.length) throw new Error("No candidate URL available under current link strategy");
		const errors = [];
		for (const entry of candidates) try {
			const resp = await fetcher(entry.url, {
				timeout: timeoutMs,
				headers: {
					"User-Agent": "any-listen-lx-source-loader-pro/1.0",
					Accept: "text/plain, text/html, application/javascript, application/json, */*"
				}
			});
			if (resp.statusCode != null && (resp.statusCode < 200 || resp.statusCode >= 300)) {
				errors.push(`${entry.url} -> HTTP ${resp.statusCode}`);
				continue;
			}
			const bodyStr = typeof resp.body === "string" ? resp.body : resp.body != null ? JSON.stringify(resp.body) : "";
			if (!bodyStr.trim()) {
				errors.push(`${entry.url} -> empty body`);
				continue;
			}
			if (validator && !validator(bodyStr)) {
				errors.push(`${entry.url} -> invalid script content`);
				continue;
			}
			return {
				text: bodyStr,
				usedUrl: entry.url,
				activeUrlType: entry.urlType
			};
		} catch (error) {
			errors.push(`${entry.url} -> ${error.message}`);
		}
		throw new Error(`All candidate URLs failed: ${errors.slice(0, 3).join(" | ")}`);
	};
	var downloadScriptWithStrategy = async (group, options, fetcher, validator) => {
		const result = await fetchTextWithFallback(buildCandidateUrls(group, options), fetcher, options.timeoutMs ?? DEFAULT_TIMEOUT_MS, validator);
		return {
			scriptRaw: result.text,
			usedUrl: result.usedUrl,
			activeUrlType: result.activeUrlType
		};
	};
	var buildDocCandidates = (rawDocUrl, options) => {
		if (!/^https?:\/\/raw\.githubusercontent\.com\//i.test(rawDocUrl)) return [{
			url: rawDocUrl,
			urlType: "direct"
		}];
		return buildCandidateUrls({
			canonicalKey: rawDocUrl,
			hintName: "README",
			fileName: "README.md",
			rawUrl: rawDocUrl,
			mirrorUrls: [],
			isGitHub: true
		}, options);
	};
	var fetchSubscriptionDocument = async (inputUrl, options, fetcher) => {
		const plan = resolveSubscriptionFetchPlan(inputUrl);
		let lastError = null;
		for (const docUrl of plan.candidateDocUrls) {
			const candidates = buildDocCandidates(docUrl, options);
			try {
				const fetched = await fetchTextWithFallback(candidates, fetcher, options.timeoutMs ?? 15e3);
				const parsed = parseSourcesFromContent(fetched.text, fetched.usedUrl, options.extraMirrors ?? []);
				if (parsed.sources.length > 0) return {
					...parsed,
					subscriptionName: parsed.title || plan.defaultName,
					fetchedDocUrl: fetched.usedUrl
				};
			} catch (error) {
				lastError = error;
			}
		}
		if (plan.kind === "github_repo" && plan.githubRepo) {
			const { owner, repo, branch } = plan.githubRepo;
			const branches = branch ? [branch] : ["main", "master"];
			for (const b of branches) {
				const treeApiUrl = `https://api.github.com/repos/${owner}/${repo}/git/trees/${b}?recursive=1`;
				try {
					const resp = await fetcher(treeApiUrl, {
						timeout: options.timeoutMs ?? 15e3,
						headers: {
							"User-Agent": "any-listen-lx-source-loader-pro/1.0",
							Accept: "application/vnd.github+json"
						}
					});
					if (resp.statusCode && (resp.statusCode < 200 || resp.statusCode >= 300)) continue;
					const treeItems = (typeof resp.body === "string" ? JSON.parse(resp.body) : resp.body)?.tree;
					if (Array.isArray(treeItems)) {
						const sources = parseSourcesFromGitHubTree(owner, repo, b, treeItems.filter((item) => item.type === "blob" && typeof item.path === "string").map((item) => item.path), options.extraMirrors ?? []);
						if (sources.length > 0) return {
							sources,
							discoveredMirrors: [],
							subscriptionName: plan.defaultName,
							fetchedDocUrl: treeApiUrl
						};
					}
				} catch (error) {
					lastError = error;
				}
			}
		}
		throw lastError ?? /* @__PURE__ */ new Error("No LX music sources found at the given URL");
	};
	//#endregion
	//#region src/main/subscription/manager.ts
	var DEFAULT_LINK_STRATEGY = "mirror_first";
	var DEFAULT_UPDATE_INTERVAL_HOURS = "24";
	var MAX_DOWNLOAD_CONCURRENCY = 4;
	var hostTextFetcher = async (url, options) => {
		const resp = await request(url, {
			timeout: options?.timeout ?? 12e3,
			headers: options?.headers
		});
		return {
			statusCode: resp.statusCode,
			body: resp.body
		};
	};
	var getDownloadSettings = async () => {
		const [linkStrategy, customMirrorPrefix] = await configuration.getConfigs(["linkStrategy", "customMirrorPrefix"]);
		return {
			strategy: linkStrategy || DEFAULT_LINK_STRATEGY,
			customMirrorPrefix: (customMirrorPrefix || "").trim() || void 0
		};
	};
	var getSubscriptions = async () => {
		return (await configuration.getConfigs(["subscriptions"]))[0] ?? [];
	};
	var saveSubscriptions = async (subs) => {
		await configuration.setConfigs({ subscriptions: subs });
	};
	var formatTimeShort = (ts) => {
		const d = new Date(ts);
		const pad = (n) => String(n).padStart(2, "0");
		return `${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
	};
	var formatSubscriptionDesc = (sub) => {
		const parts = [`${sub.sourceCount} 个音源`];
		if (sub.lastError) parts.push(`更新失败: ${sub.lastError}`);
		else if (sub.lastSummary) parts.push(sub.lastSummary);
		if (sub.lastUpdatedAt) parts.push(`更新于 ${formatTimeShort(sub.lastUpdatedAt)}`);
		parts.push(sub.url);
		return parts.join(" · ");
	};
	var runWithConcurrency = async (items, limit, worker) => {
		const results = new Array(items.length);
		let nextIdx = 0;
		const runners = Array.from({ length: Math.min(limit, items.length) }, async () => {
			while (nextIdx < items.length) {
				const idx = nextIdx++;
				results[idx] = await worker(items[idx]);
			}
		});
		await Promise.all(runners);
		return results;
	};
	var syncSubscription = async (rawUrl, options) => {
		const fetcher = options?.fetcher ?? hostTextFetcher;
		const cleanUrl = rawUrl.trim();
		const dlSettings = await getDownloadSettings();
		const [pruneRemovedSources = false] = await configuration.getConfigs(["pruneRemovedSources"]);
		const subs = await getSubscriptions();
		const subId = options?.existingSubId || `subsrc_${(await crypto.md5(cleanUrl)).slice(0, 16)}`;
		const prevSubIdx = subs.findIndex((s) => s.id === subId || s.url === cleanUrl);
		const prevSub = prevSubIdx !== -1 ? subs[prevSubIdx] : void 0;
		const doc = await fetchSubscriptionDocument(cleanUrl, {
			...dlSettings,
			extraMirrors: prevSub?.discoveredMirrors ?? []
		}, fetcher);
		const subName = prevSub?.name || doc.subscriptionName;
		const mergedMirrors = Array.from(/* @__PURE__ */ new Set([...doc.discoveredMirrors ?? [], ...prevSub?.discoveredMirrors ?? []]));
		const downloaded = await runWithConcurrency(doc.sources, MAX_DOWNLOAD_CONCURRENCY, async (group) => {
			try {
				return {
					ok: true,
					group,
					res: await downloadScriptWithStrategy(group, {
						...dlSettings,
						extraMirrors: mergedMirrors
					}, fetcher, isLikelyLxScript)
				};
			} catch (error) {
				console.warn(`[subscription:${subName}] Download failed for ${group.hintName}: ${error.message}`);
				return {
					ok: false,
					group,
					error
				};
			}
		});
		const infos = await getImportedScripts();
		const activeCanonicalKeys = new Set(doc.sources.map((s) => s.canonicalKey));
		let added = 0;
		let updated = 0;
		let unchanged = 0;
		let failed = 0;
		const addedIds = [];
		const updatedIds = [];
		for (const item of downloaded) {
			if (!item.ok) {
				failed += 1;
				continue;
			}
			try {
				const upsertRes = await upsertScriptInList(infos, item.group.fileName, item.res.scriptRaw, {
					subscriptionId: subId,
					subscriptionName: subName,
					canonicalKey: item.group.canonicalKey,
					sourceUrl: item.res.usedUrl,
					rawUrl: item.group.rawUrl,
					mirrorUrls: item.group.mirrorUrls,
					activeUrlType: item.res.activeUrlType,
					hintName: item.group.hintName
				});
				if (upsertRes.status === "added") {
					added += 1;
					addedIds.push(upsertRes.info.id);
				} else if (upsertRes.status === "updated") {
					updated += 1;
					updatedIds.push(upsertRes.info.id);
				} else unchanged += 1;
			} catch (error) {
				failed += 1;
				console.warn(`[subscription:${subName}] Parse failed for ${item.group.hintName}: ${error.message}`);
			}
		}
		let removed = 0;
		const removedIds = [];
		const nextInfos = [];
		for (const info of infos) {
			if (info.subscriptionId === subId && info.canonicalKey && !activeCanonicalKeys.has(info.canonicalKey)) {
				removed += 1;
				removedIds.push(info.id);
				if (pruneRemovedSources) {
					await storage.removeFile(`${SCRIPTS_DIR}/${info.id}`).catch(() => {});
					continue;
				}
				const marked = {
					...info,
					upstreamRemoved: true
				};
				marked.fileDesc = formatScriptDesc(marked);
				nextInfos.push(marked);
				continue;
			}
			nextInfos.push(info);
		}
		const [enabledScripts = []] = await configuration.getConfigs(["enabledScripts"]);
		const nextEnabledScripts = removedIds.length ? enabledScripts.filter((id) => !removedIds.includes(id)) : enabledScripts;
		await saveImportedScripts(nextInfos);
		if (removedIds.length && nextEnabledScripts.length !== enabledScripts.length) await configuration.setConfigs({ enabledScripts: nextEnabledScripts });
		const summaryParts = [];
		if (added) summaryParts.push(`新增 ${added}`);
		if (updated) summaryParts.push(`更新 ${updated}`);
		if (removed) summaryParts.push(`下架 ${removed}`);
		if (failed) summaryParts.push(`失败 ${failed}`);
		if (!summaryParts.length) summaryParts.push("无变化");
		const subItem = {
			id: subId,
			name: subName,
			url: cleanUrl,
			fileDesc: "",
			discoveredMirrors: mergedMirrors,
			sourceCount: doc.sources.length,
			lastUpdatedAt: Date.now(),
			lastSummary: summaryParts.join(" / "),
			lastError: void 0
		};
		subItem.fileDesc = formatSubscriptionDesc(subItem);
		const nextSubs = [...subs];
		if (prevSubIdx !== -1) nextSubs[prevSubIdx] = subItem;
		else nextSubs.push(subItem);
		await saveSubscriptions(nextSubs);
		const [enabledSubs = []] = await configuration.getConfigs(["enabledSubscriptions"]);
		if (!enabledSubs.includes(subId)) await configuration.setConfigs({ enabledSubscriptions: [...enabledSubs, subId] });
		if (updatedIds.length && options?.onScriptsUpdated) await options.onScriptsUpdated(updatedIds);
		return {
			subscription: subItem,
			added,
			updated,
			unchanged,
			removed,
			failed,
			total: doc.sources.length,
			addedIds,
			updatedIds,
			removedIds
		};
	};
	var updateAllSubscriptions = async (options) => {
		const subs = await getSubscriptions();
		const results = [];
		const errors = [];
		for (const sub of subs) try {
			const res = await syncSubscription(sub.url, {
				existingSubId: sub.id,
				onScriptsUpdated: options?.onScriptsUpdated
			});
			results.push(res);
		} catch (error) {
			const message = error.message;
			errors.push({
				sub,
				message
			});
			const latestSubs = await getSubscriptions();
			const idx = latestSubs.findIndex((s) => s.id === sub.id);
			if (idx !== -1) {
				const failedSub = {
					...latestSubs[idx],
					lastUpdatedAt: Date.now(),
					lastError: message
				};
				failedSub.fileDesc = formatSubscriptionDesc(failedSub);
				latestSubs[idx] = failedSub;
				await saveSubscriptions(latestSubs);
			}
			console.error(t("error.updateSubscriptionFailed", {
				name: sub.name,
				message
			}));
		}
		return {
			results,
			errors
		};
	};
	var autoUpdateTimer = null;
	var autoUpdateRunning = false;
	var stopAutoUpdate = () => {
		if (autoUpdateTimer) {
			clearTimeout(autoUpdateTimer);
			autoUpdateTimer = null;
		}
	};
	var restartAutoUpdate = async (onRunUpdate) => {
		stopAutoUpdate();
		const [intervalRaw] = await configuration.getConfigs(["updateIntervalHours"]);
		const hours = Number(intervalRaw ?? DEFAULT_UPDATE_INTERVAL_HOURS);
		if (!Number.isFinite(hours) || hours <= 0) return;
		const intervalMs = Math.max(hours, 1) * 60 * 60 * 1e3;
		const scheduleNext = () => {
			autoUpdateTimer = setTimeout(() => {
				if (autoUpdateRunning) {
					scheduleNext();
					return;
				}
				autoUpdateRunning = true;
				onRunUpdate().catch((error) => {
					console.error(`[autoUpdate] Failed: ${error.message}`);
				}).finally(() => {
					autoUpdateRunning = false;
					scheduleNext();
				});
			}, intervalMs);
		};
		scheduleNext();
	};
	//#endregion
	//#region src/main/command.ts
	var formatHealthDetail = (report) => {
		return report.results.map((r) => {
			const icon = r.status === "ok" ? "🟢" : r.status === "partial" ? "🟡" : "🔴";
			const latency = typeof r.latencyMs === "number" ? ` (${r.latencyMs}ms)` : "";
			return `${icon} ${r.name}: ${r.detail}${latency}`;
		}).join("\n");
	};
	var applyAutoEnableAfterProbe = async () => {
		const [infos, enabledScripts = [], rotationEnabled = false] = await Promise.all([
			getImportedScripts(),
			configuration.getConfigs(["enabledScripts"]).then((r) => r[0] ?? []),
			configuration.getConfigs(["rotationEnabled"]).then((r) => r[0] ?? false)
		]);
		if (enabledScripts.length > 0) return [];
		const selected = selectBestValidSourceIds(infos, rotationEnabled ? null : 4);
		if (selected.length > 0) await configuration.setConfigs({ enabledScripts: selected });
		return selected;
	};
	var addSubscription = async () => {
		const inputUrl = await app.showInputDialog({
			title: t("command.addSubscriptionDialogTitle"),
			placeholder: t("command.addSubscriptionDialogPlaceholder"),
			prompt: t("command.addSubscriptionDialogPrompt")
		});
		if (!inputUrl) return;
		if (!/^https?:\/\//i.test(inputUrl.trim())) {
			app.showMessage(t("error.invalidSubscriptionUrl"), { type: "error" });
			return;
		}
		try {
			app.showMessage(t("message.subscriptionSyncing", { url: inputUrl.trim() }), { type: "info" });
			const summary = await syncSubscription(inputUrl.trim(), { onScriptsUpdated: reloadRunningScriptsByIds });
			const [checkAfterUpdate = true] = await configuration.getConfigs(["checkAfterUpdate"]);
			let healthReport = null;
			let autoEnabledIds = [];
			const idsToCheck = [...summary.addedIds, ...summary.updatedIds];
			if (checkAfterUpdate && idsToCheck.length > 0) {
				healthReport = await checkAllSourcesHealth({ targetIds: idsToCheck });
				autoEnabledIds = await applyAutoEnableAfterProbe();
			}
			const detailLines = [`订阅地址：${summary.subscription.url}`, `解析音源：${summary.total} 个（新增 ${summary.added} / 更新 ${summary.updated} / 无变化 ${summary.unchanged} / 失败 ${summary.failed}）`];
			if (healthReport) {
				detailLines.push(`测活结果：🟢 可用 ${healthReport.okCount} / 🟡 仅初始化 ${healthReport.partialCount} / 🔴 失效 ${healthReport.deadCount}（${(healthReport.durationMs / 1e3).toFixed(1)}s）`);
				if (autoEnabledIds.length > 0) detailLines.push(`已自动启用延迟最低的前 ${autoEnabledIds.length} 个可用音源。`);
				detailLines.push("", formatHealthDetail(healthReport));
			}
			app.showMessage(t("message.subscriptionAdded", {
				name: summary.subscription.name,
				count: summary.total
			}), {
				type: "info",
				modal: true,
				detail: detailLines.join("\n")
			});
		} catch (error) {
			console.error(t("error.addSubscriptionFailed", { message: error.message }));
			app.showMessage(t("error.addSubscriptionFailed", { message: error.message }), { type: "error" });
		}
	};
	var runUpdateAllSubscriptions = async (silent = false) => {
		const subs = await getSubscriptions();
		if (!subs.length) {
			if (!silent) app.showMessage(t("message.noSubscriptions"), { type: "info" });
			return;
		}
		if (!silent) app.showMessage(t("message.subscriptionsUpdating", { count: subs.length }), { type: "info" });
		const { results, errors } = await updateAllSubscriptions({ onScriptsUpdated: reloadRunningScriptsByIds });
		const changedIds = results.flatMap((r) => [...r.addedIds, ...r.updatedIds]);
		const [checkAfterUpdate = true] = await configuration.getConfigs(["checkAfterUpdate"]);
		let healthReport = null;
		if (checkAfterUpdate && changedIds.length > 0) healthReport = await checkAllSourcesHealth({ targetIds: changedIds }).catch((err) => {
			console.error(`[updateSubscriptions] Auto health check failed: ${err.message}`);
			return null;
		});
		if (!silent) {
			const detailLines = results.map((r) => `• ${r.subscription.name}：共 ${r.total} 个（新增 ${r.added} / 更新 ${r.updated} / 下架 ${r.removed} / 失败 ${r.failed}）`);
			for (const err of errors) detailLines.push(`• ${err.sub.name}：更新失败 - ${err.message}`);
			if (healthReport) detailLines.push("", `变更源自动测活：🟢 可用 ${healthReport.okCount} / 🟡 仅初始化 ${healthReport.partialCount} / 🔴 失效 ${healthReport.deadCount}`, formatHealthDetail(healthReport));
			app.showMessage(t("message.subscriptionsUpdated", { count: results.length }), {
				type: errors.length ? "warning" : "info",
				modal: true,
				detail: detailLines.join("\n")
			});
		}
	};
	var checkSources = async () => {
		const infos = await getImportedScripts();
		if (!infos.length) {
			app.showMessage(t("message.noSourcesToCheck"), { type: "info" });
			return;
		}
		try {
			app.showMessage(t("message.healthCheckStarted", { count: infos.length }), { type: "info" });
			const report = await checkAllSourcesHealth();
			const seconds = (report.durationMs / 1e3).toFixed(1);
			const header = t("message.healthCheckSummary", {
				total: report.total,
				ok: report.okCount,
				partial: report.partialCount,
				dead: report.deadCount,
				seconds
			});
			app.showMessage(header, {
				type: "info",
				modal: true,
				detail: formatHealthDetail(report)
			});
		} catch (error) {
			console.error(`[checkSources] ${error.message}`);
			app.showMessage(t("error.healthCheckFailed", { message: error.message }), { type: "error" });
		}
	};
	var enableValidSources = async () => {
		const [infos, [rotationEnabled = false]] = await Promise.all([getImportedScripts(), configuration.getConfigs(["rotationEnabled"])]);
		if (!infos.length) {
			app.showMessage(t("message.noSourcesToCheck"), { type: "info" });
			return;
		}
		const selectedIds = selectBestValidSourceIds(infos, rotationEnabled ? null : 4);
		if (!selectedIds.length) {
			app.showMessage(t("message.noValidSources"), { type: "warning" });
			return;
		}
		await configuration.setConfigs({ enabledScripts: selectedIds });
		const infoMap = new Map(infos.map((i) => [i.id, i]));
		const names = selectedIds.map((id) => infoMap.get(id)?.name || id).join("、");
		app.showMessage(t("message.validSourcesEnabled", {
			count: selectedIds.length,
			names
		}), { type: "info" });
	};
	var addLocalSource = async () => {
		await app.showOpenDialog({
			title: t("command.addLocalSourceDialogTitle"),
			canSelectFiles: true,
			canSelectMany: true,
			filters: { JavaScript: ["js"] }
		}).then(async (result) => {
			if (!result.length) return;
			for (const path of result) {
				const content = await app.readOpenDialogFile(path, "utf-8");
				const fileName = path.split(/[/\\]/).pop() ?? path;
				await addScript(fileName, content, { activeUrlType: "local" }).catch((error) => {
					console.error(t("error.addLocalSourceFailed", {
						name: fileName,
						message: error.message
					}));
					app.showMessage(t("error.addLocalSourceFailed", {
						name: fileName,
						message: error.message
					}), { type: "error" });
				});
			}
		});
	};
	var addRemoteSource = async () => {
		await app.showInputDialog({
			title: t("command.addRemoteSourceDialogTitle"),
			placeholder: t("command.addRemoteSourceDialogPlaceholder")
		}).then(async (result) => {
			if (!result || !/^https?:\/\//.test(result)) {
				app.showMessage(t("error.invalidRemoteSource"), { type: "error" });
				return;
			}
			try {
				const data = await request(result);
				if (typeof data.body !== "string") {
					app.showMessage(t("error.invalidRemoteSource"), { type: "error" });
					return;
				}
				const urlParts = result.split("/");
				let fileName = urlParts[urlParts.length - 1] || "remote_source.js";
				if (!fileName.endsWith(".js")) fileName += ".js";
				const isMirror = /gh-?proxy|gh\.llkk|moeyy|ghp\.ci|jsdelivr/i.test(result);
				const isGhRaw = /raw\.githubusercontent\.com/i.test(result);
				const activeUrlType = isMirror ? "mirror" : isGhRaw ? "github" : "direct";
				await addScript(fileName, data.body, {
					sourceUrl: result,
					activeUrlType
				});
			} catch (error) {
				console.error(t("error.addRemoteSourceFailed", { message: error.message }));
				app.showMessage(t("error.addRemoteSourceFailed", { message: error.message }), { type: "error" });
			}
		});
	};
	var fileNameRxp = /[\\/:*?#"<>|]/g;
	var filterFileName = (name) => name.replace(fileNameRxp, "");
	var exportSources = async () => {
		const [infos = []] = await configuration.getConfigs(["importedScriptSources"]);
		if (!infos.length) {
			app.showMessage(t("command.exportSourcesNoSources"), { type: "info" });
			return;
		}
		const savePath = await app.showSaveDialog({
			title: t("command.exportSourcesDialogTitle"),
			saveLabel: t("command.exportSourcesDialogSaveLabel"),
			canSelectFolder: true
		});
		if (!savePath) return;
		for (const info of infos) {
			const script = await getScript(info.id);
			let name = filterFileName(info.name || "").trim();
			name = name ? `${name}.js` : info.fileName;
			await app.writeSaveDialogFile(savePath, name, script).catch((error) => {
				console.error(t("error.exportSourcesFailed", {
					name: info.name || info.fileName,
					message: error.message
				}));
				app.showMessage(t("error.exportSourcesFailed", {
					name: info.name || info.fileName,
					message: error.message
				}), { type: "error" });
			});
		}
	};
	var initCommand = async () => {
		await Promise.all([
			command.registerCommand("addSubscription", addSubscription),
			command.registerCommand("updateSubscriptions", () => runUpdateAllSubscriptions(false)),
			command.registerCommand("checkSources", checkSources),
			command.registerCommand("enableValidSources", enableValidSources),
			command.registerCommand("addLocalSource", addLocalSource),
			command.registerCommand("addRemoteSource", addRemoteSource),
			command.registerCommand("exportSources", exportSources)
		]);
	};
	//#endregion
	//#region src/main/onlineResource/index.ts
	var initOnlineResource = async () => {
		registerResourceAction({ async musicUrl(params) {
			const quality = params.quality || "128k";
			let url = await getMusicUrl(params.musicInfo, quality);
			console.log(`${params.musicInfo.name}, ${params.musicInfo.meta.source}, ${quality}: ${url}`);
			url = await musicUtils.createProxyUrl(url, {}, (await configuration.getConfigs(["enabledCache"]))[0]);
			console.log(`proxy: ${url}`);
			return {
				quality,
				url
			};
		} });
	};
	//#endregion
	//#region src/main/index.ts
	initOnlineResource();
	var guardApplying = false;
	var syncRunningScripts = async (silentLoadError = false) => {
		const [rawEnabledIds = [], infos = [], enabledSourceLogout = false, rotationEnabled = false] = await configuration.getConfigs([
			"enabledScripts",
			"importedScriptSources",
			"enabledSourceLogout",
			"rotationEnabled"
		]);
		const infoMap = new Map(infos.map((info) => [info.id, info]));
		let validEnabledIds = rawEnabledIds.filter((id) => infoMap.has(id));
		if (!rotationEnabled && validEnabledIds.length > 4) {
			const trimmed = validEnabledIds.slice(0, 4);
			const rejectedNames = validEnabledIds.slice(4).map((id) => infoMap.get(id)?.name || id).join("、");
			validEnabledIds = trimmed;
			if (!guardApplying) {
				guardApplying = true;
				await configuration.setConfigs({ enabledScripts: trimmed }).catch((error) => {
					console.error(`Failed to rollback exceeded enabledScripts: ${error.message}`);
				}).finally(() => {
					guardApplying = false;
				});
				app.showMessage(t("message.sourceLimitReached", {
					max: 4,
					names: rejectedNames
				}), { type: "warning" });
			}
		}
		setRuntimePoolState({
			enabledIds: validEnabledIds,
			infos,
			rotation: rotationEnabled,
			enabledSourceLogout
		});
		const residentTargetIds = validEnabledIds.slice(0, 4);
		const residentSet = new Set(residentTargetIds);
		for (const running of [...scripts]) if (!residentSet.has(running.id)) await running.destroy().catch(() => {});
		const runningIds = new Set(scripts.map((s) => s.id));
		for (const id of residentTargetIds) {
			if (runningIds.has(id)) continue;
			const targetInfo = infoMap.get(id);
			if (!targetInfo) continue;
			try {
				const code = await getScript(id);
				await runScript(targetInfo.id, targetInfo, code, enabledSourceLogout, { silent: silentLoadError });
			} catch (error) {
				console.error(t("error.loadScriptFailed", {
					name: targetInfo.name || targetInfo.id,
					message: error.message
				}));
				if (!silentLoadError) app.showMessage(t("error.loadScriptFailed", {
					name: targetInfo.name || targetInfo.id,
					message: error.message
				}), { type: "error" });
			}
		}
	};
	var initScripts = async () => {
		const [infos = []] = await configuration.getConfigs(["importedScriptSources"]);
		checkFiles(infos);
		await syncRunningScripts(false);
		await restartAutoUpdate(async () => {
			await runUpdateAllSubscriptions(true);
		});
		configuration.onConfigChanged(async (keys, newConfig) => {
			if (guardApplying) return;
			if (keys.includes("enabledSourceLogout")) await updateEnabledSourceLogout(newConfig.enabledSourceLogout || false);
			if (keys.includes("enabledScripts") || keys.includes("rotationEnabled") || keys.includes("importedScriptSources")) await syncRunningScripts(false).catch((error) => {
				console.error(t("error.initScriptsFailed", { message: error.message }));
			});
			if (keys.includes("updateIntervalHours")) await restartAutoUpdate(async () => {
				await runUpdateAllSubscriptions(true);
			}).catch((error) => {
				console.error(`[autoUpdate] Restart failed: ${error.message}`);
			});
		});
	};
	initScripts().catch((error) => {
		console.error(t("error.initScriptsFailed", { message: error.message }));
	});
	initCommand().catch((error) => {
		console.error(`Failed to initialize commands: ${error.message}`);
	});
	//#endregion
})();
