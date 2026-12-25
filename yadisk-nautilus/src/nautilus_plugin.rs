#![allow(unsafe_op_in_unsafe_fn)]

use super::*;
use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int};
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::thread;

use glib_sys::{GFALSE, GList, GType, g_free, g_idle_add, g_list_append, gpointer};
use gobject_sys::{
    GClosure, GInterfaceInfo, GObject, GObjectClass, GTypeInfo, GTypeInterface, GTypeModule,
    g_object_get_type, g_object_unref, g_signal_connect_data, g_type_module_add_interface,
    g_type_module_register_type,
};
use url::Url;
use yadisk_integrations::i18n::tr;

#[repr(C)]
struct NautilusFileInfo {
    _private: [u8; 0],
}

#[repr(C)]
struct NautilusMenuItem {
    _private: [u8; 0],
}

#[repr(C)]
struct NautilusMenuProvider {
    _private: [u8; 0],
}

#[repr(C)]
struct NautilusInfoProvider {
    _private: [u8; 0],
}

#[repr(C)]
struct NautilusOperationHandle {
    _private: [u8; 0],
}

#[repr(C)]
#[derive(Clone, Copy)]
#[allow(dead_code)]
enum NautilusOperationResult {
    Complete = 0,
    Failed = 1,
    InProgress = 2,
}

#[repr(C)]
struct NautilusInfoProviderInterface {
    g_iface: GTypeInterface,
    update_file_info: Option<
        unsafe extern "C" fn(
            provider: *mut NautilusInfoProvider,
            file: *mut NautilusFileInfo,
            update_complete: *mut GClosure,
            handle: *mut *mut NautilusOperationHandle,
        ) -> NautilusOperationResult,
    >,
    cancel_update: Option<
        unsafe extern "C" fn(
            provider: *mut NautilusInfoProvider,
            handle: *mut NautilusOperationHandle,
        ),
    >,
}

#[repr(C)]
struct NautilusMenuProviderInterface {
    g_iface: GTypeInterface,
    get_file_items: Option<
        unsafe extern "C" fn(provider: *mut NautilusMenuProvider, files: *mut GList) -> *mut GList,
    >,
    get_background_items: Option<
        unsafe extern "C" fn(
            provider: *mut NautilusMenuProvider,
            current_folder: *mut NautilusFileInfo,
        ) -> *mut GList,
    >,
}

#[link(name = "nautilus-extension")]
unsafe extern "C" {
    fn nautilus_info_provider_get_type() -> GType;
    fn nautilus_menu_provider_get_type() -> GType;

    fn nautilus_file_info_get_uri(file_info: *mut NautilusFileInfo) -> *mut c_char;
    fn nautilus_file_info_add_emblem(file_info: *mut NautilusFileInfo, emblem_name: *const c_char);
    fn nautilus_file_info_add_string_attribute(
        file_info: *mut NautilusFileInfo,
        attribute_name: *const c_char,
        value: *const c_char,
    );
    fn nautilus_file_info_invalidate_extension_info(file_info: *mut NautilusFileInfo);
    fn nautilus_file_info_lookup_for_uri(uri: *const c_char) -> *mut NautilusFileInfo;

    fn nautilus_menu_item_new(
        name: *const c_char,
        label: *const c_char,
        tip: *const c_char,
        icon: *const c_char,
    ) -> *mut NautilusMenuItem;
}

struct ActionContext {
    action: NautilusAction,
    local_paths: Vec<PathBuf>,
}

/// What the interface thread needs. It never waits for the daemon, only for this
/// lock, which is held for memory access alone.
struct PluginState {
    sync_root: PathBuf,
    cache: StateCache,
}

static STATE: OnceLock<Mutex<PluginState>> = OnceLock::new();
static SIGNAL_THREAD_STARTED: AtomicBool = AtomicBool::new(false);
static REGISTERED_TYPE: AtomicUsize = AtomicUsize::new(0);
static REGISTERED_TYPES: OnceLock<[GType; 1]> = OnceLock::new();

#[unsafe(no_mangle)]
pub unsafe extern "C" fn nautilus_module_initialize(module: *mut GTypeModule) {
    if module.is_null() {
        return;
    }
    let registered = ensure_registered_type(module);
    let _ = REGISTERED_TYPES.set([registered]);
    start_signal_thread_once();
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn nautilus_module_shutdown() {}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn nautilus_module_list_types(
    types: *mut *const GType,
    num_types: *mut c_int,
) {
    if !types.is_null() {
        if let Some(registered) = REGISTERED_TYPES.get() {
            *types = registered.as_ptr();
        } else {
            *types = ptr::null();
        }
    }
    if !num_types.is_null() {
        *num_types = if REGISTERED_TYPES.get().is_some() {
            1
        } else {
            0
        };
    }
}

fn ensure_registered_type(module: *mut GTypeModule) -> GType {
    let existing = REGISTERED_TYPE.load(Ordering::SeqCst);
    if existing != 0 {
        return existing as GType;
    }
    let registered = unsafe { register_extension_type(module) };
    REGISTERED_TYPE.store(registered as usize, Ordering::SeqCst);
    registered
}

unsafe fn register_extension_type(module: *mut GTypeModule) -> GType {
    let type_name = CString::new("YadiskRustExtension").expect("valid type name");

    let mut type_info: GTypeInfo = std::mem::zeroed();
    type_info.class_size = std::mem::size_of::<GObjectClass>() as u16;
    type_info.instance_size = std::mem::size_of::<GObject>() as u16;

    let extension_type = g_type_module_register_type(
        module,
        g_object_get_type(),
        type_name.as_ptr(),
        &type_info,
        0,
    );

    let mut info_iface: GInterfaceInfo = std::mem::zeroed();
    info_iface.interface_init = Some(info_provider_iface_init);

    let mut menu_iface: GInterfaceInfo = std::mem::zeroed();
    menu_iface.interface_init = Some(menu_provider_iface_init);

    g_type_module_add_interface(
        module,
        extension_type,
        nautilus_info_provider_get_type(),
        &info_iface,
    );
    g_type_module_add_interface(
        module,
        extension_type,
        nautilus_menu_provider_get_type(),
        &menu_iface,
    );

    extension_type
}

unsafe extern "C" fn info_provider_iface_init(iface: gpointer, _iface_data: gpointer) {
    let iface = iface as *mut NautilusInfoProviderInterface;
    if iface.is_null() {
        return;
    }
    (*iface).update_file_info = Some(info_provider_update_file_info);
    (*iface).cancel_update = Some(info_provider_cancel_update);
}

unsafe extern "C" fn menu_provider_iface_init(iface: gpointer, _iface_data: gpointer) {
    let iface = iface as *mut NautilusMenuProviderInterface;
    if iface.is_null() {
        return;
    }
    (*iface).get_file_items = Some(menu_provider_get_file_items);
    (*iface).get_background_items = None;
}

unsafe extern "C" fn info_provider_update_file_info(
    _provider: *mut NautilusInfoProvider,
    file: *mut NautilusFileInfo,
    _update_complete: *mut GClosure,
    _handle: *mut *mut NautilusOperationHandle,
) -> NautilusOperationResult {
    // Files outside of the sync folder and files the daemon does not know stay
    // without an emblem.
    let Some(state) = file_info_to_local_path(file).and_then(|path| {
        let mut plugin = plugin_state();
        let remote = map_local_to_remote(&path, &plugin.sync_root)?;
        plugin.cache.show(&remote)
    }) else {
        return NautilusOperationResult::Complete;
    };

    let emblem = CString::new(emblem_for_state(state)).expect("valid emblem");
    let attr_state_name = CString::new("yadisk::state").expect("valid attr name");
    let attr_status_name = CString::new("yadisk::status").expect("valid attr name");
    let attr_state_value = CString::new(state.as_dbus()).expect("valid attr value");
    let attr_status_value = CString::new(state.badge_label()).expect("valid attr value");

    nautilus_file_info_add_emblem(file, emblem.as_ptr());
    nautilus_file_info_add_string_attribute(
        file,
        attr_state_name.as_ptr(),
        attr_state_value.as_ptr(),
    );
    nautilus_file_info_add_string_attribute(
        file,
        attr_status_name.as_ptr(),
        attr_status_value.as_ptr(),
    );

    NautilusOperationResult::Complete
}

unsafe extern "C" fn info_provider_cancel_update(
    _provider: *mut NautilusInfoProvider,
    _handle: *mut NautilusOperationHandle,
) {
}

unsafe extern "C" fn menu_provider_get_file_items(
    _provider: *mut NautilusMenuProvider,
    files: *mut GList,
) -> *mut GList {
    let selection: Vec<_> = {
        let plugin = plugin_state();
        file_infos_to_local_paths(files)
            .into_iter()
            .filter_map(|path| {
                let remote = map_local_to_remote(&path, &plugin.sync_root)?;
                let state = plugin.cache.get(&remote);
                Some((path, state))
            })
            .collect()
    };
    let mut items: *mut GList = ptr::null_mut();
    for (action, local_paths) in menu_for_selection(&selection) {
        let item = create_menu_item(
            &format!("YadiskRust::{}", action.id()),
            action.label().as_str(),
            tr("Yandex Disk action").as_str(),
        );
        if item.is_null() {
            continue;
        }
        attach_action_context(
            item,
            ActionContext {
                action,
                local_paths,
            },
        );
        items = g_list_append(items, item as gpointer);
    }
    items
}

fn create_menu_item(name: &str, label: &str, tip: &str) -> *mut NautilusMenuItem {
    let Ok(name) = CString::new(name) else {
        return ptr::null_mut();
    };
    let Ok(label) = CString::new(label) else {
        return ptr::null_mut();
    };
    let Ok(tip) = CString::new(tip) else {
        return ptr::null_mut();
    };
    unsafe { nautilus_menu_item_new(name.as_ptr(), label.as_ptr(), tip.as_ptr(), ptr::null()) }
}

fn attach_action_context(item: *mut NautilusMenuItem, context: ActionContext) {
    #[allow(clippy::missing_transmute_annotations)]
    let callback = Some(unsafe {
        std::mem::transmute::<
            unsafe extern "C" fn(*mut NautilusMenuItem, gpointer),
            unsafe extern "C" fn(),
        >(menu_item_activate_cb)
    });

    unsafe {
        // The signal owns the context and frees it together with the menu item.
        g_signal_connect_data(
            item as *mut GObject,
            c"activate".as_ptr(),
            callback,
            Box::into_raw(Box::new(context)) as gpointer,
            Some(free_action_context),
            0,
        );
    }
}

unsafe extern "C" fn free_action_context(data: gpointer, _closure: *mut GClosure) {
    drop(Box::from_raw(data as *mut ActionContext));
}

unsafe extern "C" fn menu_item_activate_cb(_item: *mut NautilusMenuItem, user_data: gpointer) {
    let context = &*(user_data as *const ActionContext);
    let action = context.action;
    let sync_root = plugin_state().sync_root.clone();
    let remote_paths: Vec<_> = context
        .local_paths
        .iter()
        .filter_map(|path| map_local_to_remote(path, &sync_root))
        .collect();
    // The new states arrive as signals.
    thread::spawn(move || {
        let client = match SyncDbusClient::connect_session() {
            Ok(client) => client,
            Err(err) => {
                eprintln!("[yadisk-nautilus] action {action:?} failed: {err}");
                return;
            }
        };
        let mut failures = Vec::new();
        for path in remote_paths {
            if let Err(err) = client.perform_action(&path, action) {
                eprintln!("[yadisk-nautilus] action {action:?} failed for {path}: {err}");
                failures.push((path, err));
            }
        }
        if let Err(err) = client.show_failure(action, &failures) {
            eprintln!("[yadisk-nautilus] failed to show a notification: {err}");
        }
    });
}

fn file_infos_to_local_paths(mut files: *mut GList) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    unsafe {
        while !files.is_null() {
            let file_info = (*files).data as *mut NautilusFileInfo;
            if let Some(path) = file_info_to_local_path(file_info) {
                paths.push(path);
            }
            files = (*files).next;
        }
    }
    paths
}

fn file_info_to_local_path(file_info: *mut NautilusFileInfo) -> Option<PathBuf> {
    if file_info.is_null() {
        return None;
    }

    unsafe {
        let uri_ptr = nautilus_file_info_get_uri(file_info);
        if uri_ptr.is_null() {
            return None;
        }

        let uri = CStr::from_ptr(uri_ptr).to_string_lossy().into_owned();
        g_free(uri_ptr as gpointer);

        let parsed = Url::parse(&uri).ok()?;
        if parsed.scheme() != "file" {
            return None;
        }
        parsed.to_file_path().ok()
    }
}

/// Asks Files to draw these paths again. Works from any thread.
fn queue_refresh(local_paths: Vec<PathBuf>) {
    if local_paths.is_empty() {
        return;
    }
    let data = Box::into_raw(Box::new(local_paths)) as gpointer;
    unsafe {
        g_idle_add(Some(refresh_cb), data);
    }
}

unsafe extern "C" fn refresh_cb(data: gpointer) -> glib_sys::gboolean {
    let paths = Box::from_raw(data as *mut Vec<PathBuf>);
    for path in paths.iter() {
        invalidate_file_info_for_local_path(path);
    }
    GFALSE
}

include!("nautilus_plugin_runtime.rs");
