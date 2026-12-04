let activeListId = null;

/* ---------------- API helpers ---------------- */

async function api(method, url, body = null) {
    const opts = {
        method,
        headers: { "Content-Type": "application/json" }
    };
    if (body) {
        opts.body = JSON.stringify(body);
    }
    
    const res = await fetch(url, opts);
    if (!res.ok) {
        throw new Error(await res.text());
    }
    return res.json();
}

/* ---------------- List actions ---------------- */

async function createList() {
    const res = await api("POST", "/list", { name: null });
    activeListId = res["list_id"];
    document.getElementById("list-id-input").value = activeListId;
    refreshList(res);
}

async function loadList() {
    try {
        const id = document.getElementById("list-id-input").value;
        if (!id) return alert("List ID required");
        activeListId = id;
        await getList();
    } catch (err) {
        console.error(err);
        alert(err.message);
    }
}

async function getList() {
    if (!activeListId) return;
    
    const list = await api("GET", `/list/${activeListId}`);
    renderItems(list["list"]);
    debug(list);
}

async function deleteList() {
    if (!activeListId) return alert("No active list to delete");

    const res = await fetch(`/list/${activeListId}`, { method: "DELETE" });
    if (!res.ok) {
        const text = await res.text();
        alert("Error deleting list: " + text);
        return;
    }

    activeListId = null;
    document.getElementById("list-id-input").value = "";
    document.getElementById("items-body").innerHTML = "";
    debug({ message: "List deleted" });
}

function refreshList(list) {
    console.log(list)
    if (!activeListId) return;
    renderItems(list["list"]);
    debug(list);
}

/* ---------------- Item actions ---------------- */

async function addItem() {
    if (!activeListId) return alert("No active list");

    const name = document.getElementById("item-name").value;
    const target = Number(document.getElementById("item-target").value);
    const acquired = Number(document.getElementById("item-acquired").value);

    const res = await api("POST", "/item", { name, target, acquired });
    refreshList(res);
}

async function updateTarget(name, value) {
    const res = await api("PUT", "/item/target", { name, value });
    refreshList(res);
}

async function updateAcquired(name, value) {
    const res = await api("PUT", "/item/acquired", { name, value });
    refreshList(res);
}

async function deleteItem(name) {
    const res = await api("DELETE", `/item/${name}`);
    refreshList(res);
}

/* ---------------- Rendering ---------------- */

function renderItems(items) {
    console.log(items)
    const body = document.getElementById("items-body");
    body.innerHTML = "";

    for (const [name, item] of Object.entries(items)) {
        if (item.deleted) continue;
        const tr = document.createElement("tr");

        tr.innerHTML = `
            <td>${item.value.name}</td>
            <td>
                <input type="number" value="${item.value.target_qty}" min="0"
                       onchange="updateTarget('${name}', this.value)">
            </td>
            <td>
                <input type="number" value="${item.value.acquired_qty}" min="0"
                       onchange="updateAcquired('${name}', this.value)">
            </td>
            <td>
                <button onclick="deleteItem('${name}')">Delete</button>
            </td>
        `;

        body.appendChild(tr);
    }
}

function debug(obj) {
    document.getElementById("debug").textContent =
        JSON.stringify(obj, null, 2);
}
