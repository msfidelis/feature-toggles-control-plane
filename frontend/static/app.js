const $ = (selector, root = document) => root.querySelector(selector);

const TYPE_NAMES = { bool: "booleano", string: "texto", number: "número", json: "JSON" };

let namespaces = [];
let current = null; // namespace selecionado
let listRequest = 0; // descarta respostas de listas que já foram substituídas

// ---------- API ----------

// Converter para Number corromperia inteiros grandes ao editar um JSON. Quando
// o número não sobrevive à conversão, guarda o texto original.
function parseJSON(text) {
  return JSON.parse(text, (_, value, context) =>
    typeof value === "number" && JSON.rawJSON && context?.source && String(value) !== context.source
      ? JSON.rawJSON(context.source)
      : value);
}

async function api(method, path, body) {
  let response;
  try {
    response = await fetch(`/v1/namespaces${path}`, {
      method, body, headers: body ? { "Content-Type": "application/json" } : {},
    });
  } catch {
    throw new Error("Não foi possível falar com o servidor. Verifique se ele está no ar.");
  }
  const text = await response.text();
  let data = null;
  try {
    data = parseJSON(text);
  } catch { /* tratado abaixo */ }
  if (!response.ok || data === null) {
    throw new Error(data?.error ?? `Resposta inesperada do servidor (${response.status}).`);
  }
  return data;
}

const togglePath = (namespace, key) =>
  `/${encodeURIComponent(namespace)}/toggles${key ? `/${encodeURIComponent(key)}` : ""}`;

// `value` já é texto JSON e entra sem passar por Number.
const toggleBody = ({ key, type, value, description }) =>
  `{${key ? `"key":${JSON.stringify(key)},` : ""}"type":${JSON.stringify(type)},` +
  `"description":${JSON.stringify(description)},"value":${value}}`;

// ---------- Tela ----------

function element(tag, props = {}, ...children) {
  const node = Object.assign(document.createElement(tag), props);
  node.append(...children);
  return node;
}

function showError(node, error) {
  node.textContent = error?.message ?? "";
  node.hidden = !error;
}

const pageError = (error) => showError($("#page-error"), error);

function renderNamespaces() {
  $("#namespaces").replaceChildren(...namespaces.map((name) => {
    const link = element("a", { href: `#${encodeURIComponent(name)}`, textContent: name });
    if (name === current) link.setAttribute("aria-current", "page");
    return link;
  }));
  $("#content").hidden = current === null;
  $("#empty").hidden = current !== null;
  $("#empty").replaceChildren(
    element("h2", { textContent: "Nenhum namespace" }),
    element("p", { className: "muted", textContent: "Crie um namespace para começar a cadastrar toggles." }),
  );
  $("#current").textContent = current ?? "";
  document.title = current ? `${current} · Feature toggles` : "Feature toggles";
}

function renderToggles({ revision, toggles }) {
  $("#summary").textContent = `${toggles.length} ${toggles.length === 1 ? "toggle" : "toggles"}, revisão ${revision}`;
  $("#toggles").replaceChildren(...(toggles.length
    ? toggles.map(toggleRow)
    : [element("li", { className: "nothing", textContent: "Este namespace ainda não tem toggles." })]));
}

function toggleRow(toggle) {
  const info = element("div", { className: "info" },
    element("span", { className: "key", textContent: toggle.key }),
    element("span", { className: "type", textContent: TYPE_NAMES[toggle.type] }),
    element("p", { className: "muted", textContent: toggle.description }));

  let value;
  if (toggle.type === "bool") {
    value = element("button", { className: "switch", textContent: toggle.value ? "Ligado" : "Desligado" });
    value.setAttribute("role", "switch");
    value.setAttribute("aria-checked", toggle.value);
    value.setAttribute("aria-label", toggle.key);
    value.onclick = () => flip(current, toggle, value);
  } else {
    const text = JSON.stringify(toggle.value);
    value = element("span", { className: "value", textContent: text, title: text });
  }

  const edit = element("button", { className: "small", textContent: "Editar" });
  edit.setAttribute("aria-label", `Editar ${toggle.key}`);
  edit.onclick = () => openEditor(current, toggle.key);

  const row = element("li", {}, info, value, edit);
  row.dataset.key = toggle.key;
  return row;
}

// ---------- Carga ----------

async function loadNamespaces() {
  namespaces = (await api("GET", "")).namespaces;
  let wanted = "";
  try {
    wanted = decodeURIComponent(location.hash.slice(1));
  } catch { /* hash inválido na URL */ }
  const next = namespaces.includes(wanted) ? wanted : namespaces[0] ?? null;
  if (next !== current) $("#toggles").replaceChildren();
  current = next;
  renderNamespaces();
}

async function loadToggles() {
  const request = ++listRequest;
  if (current === null) return;
  const snapshot = await api("GET", togglePath(current));
  if (request === listRequest) renderToggles(snapshot);
}

async function refresh() {
  try {
    await loadNamespaces();
    await loadToggles();
    pageError(null);
  } catch (error) {
    pageError(error);
  }
}

// ---------- Ações ----------

async function flip(namespace, toggle, button) {
  button.disabled = true;
  try {
    // O PUT substitui tudo: relê para não desfazer uma descrição alterada por
    // outra pessoa desde que a lista foi carregada.
    const { type, description } = await api("GET", togglePath(namespace, toggle.key));
    await api("PUT", togglePath(namespace, toggle.key),
      toggleBody({ type, description, value: String(!toggle.value) }));
    await refresh();
    document.querySelector(`li[data-key="${CSS.escape(toggle.key)}"] .switch`)?.focus();
  } catch (error) {
    pageError(error);
    button.disabled = false;
  }
}

// Liga um formulário em diálogo a uma ação assíncrona. Em caso de erro, o
// diálogo continua aberto com o que foi digitado.
function setupDialog(dialog, submit) {
  const form = $("form", dialog);
  const error = $(".error", dialog);
  $("[data-close]", dialog).onclick = () => dialog.close();
  form.onsubmit = async (event) => {
    event.preventDefault();
    const button = $("footer .primary", form);
    button.disabled = true;
    showError(error, null);
    try {
      await submit(form);
      dialog.close();
      await refresh();
    } catch (failure) {
      showError(error, failure);
    } finally {
      button.disabled = false;
    }
  };
  return () => {
    showError(error, null);
    dialog.showModal();
  };
}

const namespaceDialog = $("#namespace-dialog");
const showNamespaceDialog = setupDialog(namespaceDialog, async (form) => {
  const name = form.elements.name.value;
  await api("POST", "", JSON.stringify({ name }));
  history.pushState(null, "", `#${encodeURIComponent(name)}`);
});

$("#new-namespace").onclick = () => {
  $("form", namespaceDialog).reset();
  showNamespaceDialog();
};

const toggleDialog = $("#toggle-dialog");
const fields = $("form", toggleDialog).elements;
let editing = null; // { namespace, key }, com key nula ao criar

const showToggleDialog = setupDialog(toggleDialog, async () => {
  const body = { type: fields.type.value, value: readValue(), description: fields.description.value };
  if (editing.key) {
    await api("PUT", togglePath(editing.namespace, editing.key), toggleBody(body));
  } else {
    await api("POST", togglePath(editing.namespace), toggleBody({ key: fields.key.value, ...body }));
  }
});

// Devolve o valor como texto JSON, pronto para o corpo da requisição.
function readValue() {
  const type = fields.type.value;
  const raw = fields[type].value;
  if (type === "bool") return raw;
  if (type === "string") return JSON.stringify(raw);
  let parsed;
  try {
    parsed = JSON.parse(raw);
  } catch (error) {
    throw new Error(type === "json" ? `JSON inválido: ${error.message}` : "Informe um número, com ponto como separador decimal.");
  }
  if (type === "number" && !Number.isFinite(parsed)) {
    throw new Error("Informe um número, com ponto como separador decimal.");
  }
  return raw.trim();
}

function showValueField() {
  for (const label of toggleDialog.querySelectorAll("[data-type]")) {
    label.hidden = label.dataset.type !== fields.type.value;
  }
}
fields.type.onchange = showValueField;

function openToggleDialog(namespace, toggle) {
  editing = { namespace, key: toggle?.key ?? null };
  $("form", toggleDialog).reset();
  $("#toggle-heading").textContent = toggle ? "Editar toggle" : `Nova toggle em ${namespace}`;
  $("#identity-hint").textContent = toggle
    ? "Chave e tipo não podem ser alterados."
    : "Chave e tipo não poderão ser alterados depois.";
  fields.key.disabled = fields.type.disabled = Boolean(toggle);
  if (toggle) {
    fields.key.value = toggle.key;
    fields.type.value = toggle.type;
    fields.description.value = toggle.description;
    fields[toggle.type].value = toggle.type === "string"
      ? toggle.value
      : JSON.stringify(toggle.value, null, 2);
  }
  showValueField();
  showToggleDialog();
}

async function openEditor(namespace, key) {
  try {
    openToggleDialog(namespace, await api("GET", togglePath(namespace, key)));
    pageError(null);
  } catch (error) {
    pageError(error);
  }
}

$("#new-toggle").onclick = () => openToggleDialog(current, null);

// Mostra alterações feitas por outras pessoas ao voltar para a aba.
window.addEventListener("focus", refresh);
window.addEventListener("popstate", refresh);
refresh();
