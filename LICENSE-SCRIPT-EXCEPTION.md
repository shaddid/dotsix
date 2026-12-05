# dotsix Script and Resource Exception

This is an additional permission under section 7 of the GNU Affero General
Public License, version 3 (the "AGPL"). It applies to dotsix, which is
licensed under the AGPL version 3 or (at your option) any later version.

## Definitions

"dotsix" means the software in this repository and any work based on it, as
licensed under the AGPL.

A "Resource" is any script, gamemode, configuration, map, model, texture,
sound, or other content or data that:

1. is loaded, interpreted, or executed by dotsix only through its scripting
   interface or its documented mechanisms for loading resources, and
2. does not contain any part of dotsix's own source code, and is not a
   modified copy of any part of it.

The scripting interface means the functions, events, and types that dotsix
exposes to scripts (for example, through its Luau script host), including any
definition files or documentation that describe them.

## Permission

As a special exception, the copyright holders of dotsix give you permission to
create, use, modify, and distribute Resources, and to run them with dotsix,
under terms of your choice, including terms that do not provide source code.

A Resource is not considered a work based on dotsix, and it is not covered by
the AGPL, only because it uses the scripting interface or is loaded by dotsix.
The obligations of the AGPL, including the obligation in its section 13 to
offer source code to users who interact with a modified version over a
network, continue to apply in full to dotsix itself and to any modified
version of it.

## Scope

This exception does not apply to:

- changes to dotsix's own source code, including changes to the script host,
  the scripting interface, or the server, client, or protocol code;
- native code (for example, compiled plugins or libraries) that is linked into
  dotsix or loaded into its process by means other than the scripting
  interface.

## Keeping or removing this exception

If you modify dotsix, you may extend this exception to your version, but you
are not required to. If you do not wish to, delete this exception from your
version.
