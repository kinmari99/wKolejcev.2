const info = {how:['Jak to działa?','Wybierz specjalizację i lokalizację, a następnie porównaj terminy wizyt. Możesz wyszukać najszybsze terminy, sprawdzić jaki jest średni czas oczekiwania w najbliższej okolicy lub znaleźć optymalne terminy blisko i szybko Ciebie.'],data:['O danych','Docelowym źródłem danych jest NFZ - informator o terminach leczenia.'],contact:['Kontakt','KS&KZ']};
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
        if(!wyniki.length){const li=document.createElement('li');li.className='empty';li.textContent=!gotowe&&!blad?'Wczytywanie danych…':blad?'Nie udało się wczytać danych. Uruchom Live Server.':'Brak pasujących wyników';li.setAttribute('role','presentation');lista.append(li);}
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
autocomplete('miasto','data/miasta.json');
autocomplete('specializacja','data/specjalizacje.json',true);

const ekranRaportu = document.querySelector('[data-report]');
if (ekranRaportu) {
    const parametry = new URLSearchParams(location.search);
    for (const pole of ['specializacja', 'miasto', 'radius']) {
        const wartosc = parametry.get(pole);
        document.getElementById('result-' + pole).textContent = wartosc ? wartosc + (pole === 'radius' ? ' km' : '') : '—';
    }
    if (parametry.has('radiusWybrany')) parametry.set('radius', parametry.get('radiusWybrany'));
    parametry.delete('radiusWybrany');
    parametry.delete('tryb');
    for (const id of ['report-back', 'report-edit']) document.getElementById(id).href = 'wyszukiwarka.html?' + parametry.toString();
}
