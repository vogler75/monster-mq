// Tests of the config editor in web/js/app.js. Run them with: node --test setup/test/editor.test.js
const assert = require('node:assert');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');

class Element {
  constructor(tag) { Object.assign(this, { tag, children: [], style: {}, listeners: [] }); }
  appendChild(child) { this.children.push(child); }
  addEventListener(name, listener) { this.listeners.push(listener); }
  find(...tags) { return tags.includes(this.tag) ? this : this.children.map(c => c.find(...tags)).find(Boolean); }
  type(text) { this.value = text; this.listeners.forEach(listener => listener()); }
}

const app = vm.createContext({ document: { createElement: tag => new Element(tag), addEventListener() {} } });
vm.runInContext(fs.readFileSync(path.join(__dirname, '../web/js/app.js'), 'utf8'), app);
const schema = JSON.parse(fs.readFileSync(path.join(__dirname, '../../broker/yaml-json-schema.json'), 'utf8')).properties;
// Objects of another context are not equal to ours
const plain = (value) => value === undefined ? undefined : JSON.parse(JSON.stringify(value));

test('lists and free objects stay what they are', () => {
  for (const [name, field, value, edited, wrong] of [
    ['Config', schema.Zenoh.properties.Config, { scouting: { multicast: { enabled: false } } }, { listen: { endpoints: ['tcp/0.0.0.0:7447'] } }, '[]'],
    ['Allow', schema.Zenoh.properties.Allow, ['a/#'], ['a/#', 'b/#'], '{}'],
    ['ArchiveGroups', schema.ArchiveGroups, [{ Name: 'Default' }], [{ Name: 'Other' }], '"a"']
  ]) {
    let result = value;
    const input = app.buildFieldControl(name, field, value, (changed) => { result = changed; }).find('input', 'textarea');
    assert.deepStrictEqual(JSON.parse(input.value), value, name);

    input.type(JSON.stringify(edited));
    assert.deepStrictEqual(plain(result), edited, name);
    for (const text of ['{ a: b', wrong, 'null']) input.type(text);
    assert.deepStrictEqual(plain(result), edited, `${name} keeps the last valid value`);
    input.type('');
    assert.strictEqual(result, undefined, name);
  }
});

test('the written YAML means the same as the settings', () => {
  assert.strictEqual(app.dumpObjectToYaml({
    NodeName: 'broker-a', TCP: 1883, Url: 'jdbc:postgresql://localhost/a', Path: 'C:\\data', Empty: '', None: null,
    Words: { Text: 'on', Number: '12', Filter: '*', Comment: 'change#me', Quote: 'a"b' },
    Zenoh: { Allow: ['#', 'a"b'], Connect: [], Config: { access_control: { rules: [{ id: 'r', messages: ['put'] }, [1, 'a']] }, other: {} } }
  }), `NodeName: broker-a
TCP: 1883
Url: "jdbc:postgresql://localhost/a"
Path: "C:\\\\data"
Empty: ""
None: null
Words:
  Text: "on"
  Number: "12"
  Filter: "*"
  Comment: "change#me"
  Quote: "a\\"b"
Zenoh:
  Allow: ["#", "a\\"b"]
  Connect: []
  Config:
    access_control:
      rules:
        - id: r
          messages: ["put"]
        - [1,"a"]
    other: {}
`);
});
