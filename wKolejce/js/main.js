const info = {how:['Jak to działa?','Wybierz specjalizację i lokalizację, a następnie porównaj średni czas oczekiwania i orientacyjne odległości.'],data:['O danych','Źródłem danych jest NFZ. Średni czas oczekiwania nie jest gwarantowanym terminem wizyty.'],contact:['Kontakt','KS&KZ']};
const dialog=document.querySelector('#info');
document.querySelectorAll('[data-info]').forEach(button=>button.addEventListener('click',()=>{const [title,text]=info[button.dataset.info];document.querySelector('#info-title').textContent=title;document.querySelector('#info-text').textContent=text;dialog.showModal();}));
const menu=document.querySelector('.menu');menu?.addEventListener('click',()=>{const open=document.querySelector('#nav').classList.toggle('open');menu.setAttribute('aria-expanded',String(open));});

const raporty = { najszybszy: 'raport-najszybszy.html', najblizsze: 'raport-najblizsze.html', optymalny: 'raport-optymalny.html' };
const formularz = document.querySelector('#search-form');
if (formularz) {
formularz.addEventListener('submit', (event) => {
    event.preventDefault();
    if (!formularz.elements.miasto.value.trim() || !formularz.elements.specializacja.value.trim()) return;
    const tryb = event.submitter?.value || 'najszybszy';
    const dane = new URLSearchParams(new FormData(formularz));
    dane.set('specializacja', formularz.elements.specializacja.value.trim());
    dane.set('miasto', dane.get('miasto').trim());
    dane.set('tryb', tryb);
    if (tryb === 'najszybszy') { dane.set('radiusWybrany', dane.get('radius')); dane.set('radius', '0'); }
    window.location.href = raporty[tryb] + '?' + dane.toString();
});

const poprzednie = new URLSearchParams(location.search);
for (const pole of ['specializacja', 'miasto', 'radius']) {
    if (poprzednie.has(pole)) formularz.elements[pole].value = poprzednie.get(pole);
}

}

const normalizuj = s => s.trim().toLocaleLowerCase('pl').normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/ł/g, 'l');
async function autocomplete(id, plik, pelnaLista = false) {
    const input = document.getElementById(id);
    if (!input) return;
    const lista = document.createElement('ul');
    lista.id = id + '-podpowiedzi'; lista.className = 'suggestions'; lista.hidden = true;
    lista.setAttribute('role','listbox');
    input.parentElement.append(lista);
    input.setAttribute('role','combobox'); input.setAttribute('aria-autocomplete','list');
    input.setAttribute('aria-controls',lista.id); input.setAttribute('aria-expanded','false'); input.autocomplete='off';
    let dane=[], wyniki=[], aktywny=-1, blad=false, gotowe=false;
    const toggle=input.parentElement.querySelector(".combo-toggle");
    function sprawdz(){if(!pelnaLista)return; const match=dane.find(x=>normalizuj(x)===normalizuj(input.value)); input.setCustomValidity(!gotowe?"Lista specjalizacji jest niedostępna.":match||!input.value?"":"Wybierz specjalizację z listy."); return match;}
    if(pelnaLista) input.setCustomValidity("Trwa wczytywanie specjalizacji.");
    function zamknij(){lista.hidden=true; input.setAttribute('aria-expanded','false'); input.removeAttribute('aria-activedescendant'); aktywny=-1; toggle?.setAttribute('aria-expanded','false');}
    function wybierz(wartosc){input.value=wartosc; sprawdz(); zamknij();}
    function zaznacz(i){aktywny=i; [...lista.children].forEach((el,j)=>el.setAttribute('aria-selected',String(j===i))); const el=lista.children[i]; if(el){input.setAttribute('aria-activedescendant',el.id);el.scrollIntoView({block:'nearest'});}}
    function pokaz(wszystkie=false){
        const q=wszystkie===true?"":normalizuj(input.value); lista.replaceChildren(); aktywny=-1; input.removeAttribute('aria-activedescendant');
        if(!pelnaLista && q.length<2){zamknij();return;}
        wyniki=dane.filter(x=>normalizuj(x).includes(q)).sort((a,b)=>Number(normalizuj(b).startsWith(q))-Number(normalizuj(a).startsWith(q))||a.localeCompare(b,'pl')).slice(0,pelnaLista?dane.length:12);
        if(!wyniki.length){const li=document.createElement('li');li.className='empty';li.textContent=!gotowe&&!blad?'Wczytywanie danych…':blad?'Nie udało się pobrać danych. Sprawdź, czy backend działa.':'Brak pasujących wyników';li.setAttribute('role','presentation');lista.append(li);}
        wyniki.forEach((x,i)=>{const li=document.createElement('li');li.id=lista.id+'-'+i;li.setAttribute('role','option');li.setAttribute('aria-selected','false');li.textContent=x;li.addEventListener('pointerdown',e=>e.preventDefault());li.addEventListener('click',()=>wybierz(x));lista.append(li);});
        lista.hidden=false;input.setAttribute('aria-expanded','true');toggle?.setAttribute('aria-expanded','true');
    }
    input.addEventListener('input',()=>{sprawdz();pokaz();});input.addEventListener('focus',()=>pokaz(pelnaLista));input.addEventListener('blur',()=>{const match=sprawdz();if(match)input.value=match;zamknij();});
    toggle?.addEventListener('pointerdown',e=>e.preventDefault());
    toggle?.addEventListener('click',()=>{if(!lista.hidden){zamknij();return;} input.focus();pokaz(true);});
    toggle?.addEventListener('blur',e=>{if(e.relatedTarget!==input)zamknij();});
    input.addEventListener('keydown',e=>{
        if(e.key==='Escape'){zamknij();return;}
        if(e.key==='ArrowDown'||e.key==='ArrowUp'){if(lista.hidden)pokaz();if(wyniki.length&&!lista.hidden){e.preventDefault();zaznacz(aktywny<0?(e.key==='ArrowDown'?0:wyniki.length-1):(aktywny+(e.key==='ArrowDown'?1:-1)+wyniki.length)%wyniki.length);}}
        if(e.key==='Enter'&&!lista.hidden&&wyniki.length){e.preventDefault();wybierz(wyniki[aktywny<0?0:aktywny]);}
    });
    try{const r=await fetch(plik);if(!r.ok)throw Error(r.status);dane=await r.json();gotowe=true;}catch(e){blad=true;console.error('Błąd danych autocomplete:',e);}
    sprawdz();
    if(document.activeElement===input)pokaz(pelnaLista&&!input.value);
}

  const API_URL = 'http://127.0.0.1:8000';

  autocomplete('miasto', `${API_URL}/api/cities`);
  autocomplete('specializacja', `${API_URL}/api/benefits`, true);
  


const ekranRaportu = document.querySelector('[data-report]');
if (ekranRaportu) {
    const params = new URLSearchParams(location.search);
    const tryb = ekranRaportu.dataset.report;
    const panel = ekranRaportu.querySelector('.results-panel');
    const empty = panel.querySelector('.results-empty');
    const heading = empty.querySelector('h2');
    const count = panel.querySelector('.results-top span');
    const rows = document.createElement('div');
    rows.className = 'results-list';
    panel.append(rows);
    const note = document.createElement('p');
    note.className = 'results-note';
    note.textContent = 'Przypadek stabilny. Średni czas oczekiwania NFZ nie jest terminem wizyty.' + (tryb === 'najszybszy' ? '' : ' Odległość w linii prostej między miejscowościami lub dzielnicami; pominięto placówki bez współrzędnych.');
    panel.before(note);
    const message = document.createElement('p');
    heading.after(message);
    const choices = document.createElement('div');
    choices.className = 'location-choices';
    message.after(choices);
    count.setAttribute('aria-live', 'polite');
    empty.setAttribute('aria-live', 'polite');
    for (const pole of ['specializacja', 'miasto', 'radius']) {
        const value = params.get(pole);
        document.getElementById('result-' + pole).textContent = pole === 'radius' && tryb === 'najszybszy' ? 'Tylko wybrane miasto' : value ? value + (pole === 'radius' ? ' km' : '') : '—';
    }
    const back = new URLSearchParams(params);
    if (back.has('radiusWybrany')) back.set('radius', back.get('radiusWybrany'));
    back.delete('radiusWybrany'); back.delete('tryb'); back.delete('voivodeship_key');
    for (const id of ['report-back', 'report-edit']) document.getElementById(id).href = 'wyszukiwarka.html?' + back.toString();
    const format = new Intl.NumberFormat('pl-PL', {maximumFractionDigits: 2});
    function metric(value, unit) {
        return value == null || !Number.isFinite(Number(value)) ? 'Brak danych' : format.format(Number(value)) + ' ' + unit;
    }
    function el(tag, value, cls) {
        const node = document.createElement(tag);
        node.textContent = value;
        if (cls) node.className = cls;
        return node;
    }
    function render(record) {
        const row = document.createElement('article'); row.className = 'result-row';
        const provider = document.createElement('div');
        provider.append(el('strong', `${record.rank}. ${record.provider_display_name || record.internal_provider_name || record.provider_name || 'Placówka'}`));
        if (record.tel_number) provider.append(el('small', 'Tel. ' + record.tel_number));
        const address = el('div', record.address || record.city || 'Brak adresu');
        const values = document.createElement('div'); values.className = 'result-metrics';
        if (tryb !== 'najblizsze') values.append(el('strong', metric(record.waiting_days, 'dni')), el('small', 'Średni czas oczekiwania'));
        if (tryb !== 'najszybszy') values.append(el('strong', metric(record.distance_km, 'km')), el('small', 'Orientacyjna odległość'));
        row.append(provider, address, values); return row;
    }
    async function loadResults() {
        rows.replaceChildren(); choices.replaceChildren(); empty.hidden = false;
        heading.textContent = 'Wczytywanie wyników…'; message.textContent = ''; count.textContent = 'Wczytywanie…';
        panel.setAttribute('aria-busy', 'true');
        try {
            if (!params.get('specializacja') || !params.get('miasto')) throw new Error('Wybierz świadczenie i miejscowość w wyszukiwarce.');
            const query = new URLSearchParams({specializacja: params.get('specializacja'), miasto: params.get('miasto'), radius: tryb === 'najszybszy' ? '0' : params.get('radius') || '20', tryb, przypadek: 'STABILNY'});
            if (params.has('voivodeship_key')) query.set('voivodeship_key', params.get('voivodeship_key'));
            const response = await fetch(`${API_URL}/api/search?${query}`);
            const data = await response.json();
            if (!response.ok) {
                const detail = data.detail;
                if (response.status === 409 && Array.isArray(detail?.locations)) {
                    const unique = new Map(detail.locations.map(x => [x.voivodeship_key, x]));
                    if (unique.size > 1) {
                        for (const loc of unique.values()) {
                            const button = el('button', loc.voivodeship_name, 'location-choice');
                            button.type = 'button';
                            button.addEventListener('click', () => {params.set('voivodeship_key', loc.voivodeship_key); location.search = params.toString();});
                            choices.append(button);
                        }
                    }
                }
                throw new Error(typeof detail === 'string' ? detail : detail?.message || 'Nie udało się pobrać wyników.');
            }
            if (!Array.isArray(data.results)) throw new Error('Nieprawidłowa odpowiedź API.');
            count.textContent = `Liczba wyników: ${data.total_results ?? data.results.length}`;
            if (!data.results.length) { heading.textContent = 'Brak wyników'; message.textContent = 'Zmień świadczenie, miejscowość lub promień wyszukiwania.'; return; }
            const fragment = document.createDocumentFragment();
            data.results.forEach(record => fragment.append(render(record)));
            rows.append(fragment); empty.hidden = true;
        } catch (error) {
            heading.textContent = 'Nie udało się wyświetlić wyników';
            message.textContent = error instanceof TypeError ? 'Sprawdź, czy backend FastAPI działa na porcie 8000.' : error.message;
            count.textContent = 'Brak wyników do wyświetlenia';
        } finally { panel.setAttribute('aria-busy', 'false'); }
    }
    loadResults();
}
