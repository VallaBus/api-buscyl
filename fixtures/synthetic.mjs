// Synthetic identifiers, coordinates and times for offline tests only.
export const id = n => '00000000-0000-4000-8000-' + String(n).padStart(12,'0');
export const lines = [1,2].map(n => ({
  iIdLinea:id(n), sCodigoPublico:'T'+n, sDenominacion:'Synthetic '+n,
  iIdFlota:'TEST', ltIdOperador:['TEST'], sLineType:'Metropolitana', iColor:0x224466
}));
export const routes = [1,2].map(n => ({
  iIdLinea:id(n), iIdLineaTrayecto:id(10+n), sDenominacion:'Synthetic route '+n,
  sTextoPI:'Synthetic terminus'
}));
export const stops = [1,2].map(n => ({
  iIdParada:id(20+n), sDenominacion:'Synthetic stop '+n, dLat:40+n/100, dLong:-3
}));
export const operator = {iIdOperator:'TEST',sName:'Synthetic operator',sUrl:'https://example.org'};
export const shape = stops.map(s => ({dLat:s.dLat,dLong:s.dLong}));
export function trips(routeId,date) {
  const n = routeId === id(11) ? 1 : 2;
  return [{iIdExpedicion:id(30+n),iIdLineaTrayecto:routeId,
    dtHora:date+'T10:00:00Z',dtHoraLlegada:date+'T10:10:00Z'}];
}
export function arrivals(date) {
  return stops.map((s,i) => ({iIdParada:s.iIdParada,iOrden:i,
    dtHora:date+(i ? 'T10:10:00Z' : 'T10:00:00Z')}));
}
