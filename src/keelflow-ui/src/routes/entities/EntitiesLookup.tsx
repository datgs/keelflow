import { EntityCombobox } from "../../components/combobox/EntityCombobox";

export function EntitiesLookup() {
  return (
    <div className="space-y-4">
      <div>
        <h1 className="text-lg font-semibold">Entities</h1>
        <p className="text-sm text-slate-500">
          look up an entity by id — results are bounded and filtered
          server-side
        </p>
      </div>
      <EntityCombobox />
    </div>
  );
}
