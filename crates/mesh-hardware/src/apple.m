#import <Foundation/Foundation.h>
#import <IOKit/IOKitLib.h>
#import <IOKit/ps/IOPowerSources.h>
#import <IOKit/ps/IOPSKeys.h>
#import <Metal/Metal.h>
#include <mach/mach.h>
#include <string.h>

static NSMutableDictionary *registry_gpus(void) {
    io_iterator_t iterator = IO_OBJECT_NULL;
    if (IOServiceGetMatchingServices(kIOMainPortDefault, IOServiceMatching("IOAccelerator"),
                                     &iterator) != KERN_SUCCESS) return nil;
    NSMutableDictionary *devices = [NSMutableDictionary dictionary];
    io_service_t service;
    while ((service = IOIteratorNext(iterator)) != IO_OBJECT_NULL) {
        uint64_t identifier = 0;
        id model = CFBridgingRelease(IORegistryEntryCreateCFProperty(service, CFSTR("model"),
                                      kCFAllocatorDefault, 0));
        id cores = CFBridgingRelease(IORegistryEntryCreateCFProperty(service, CFSTR("gpu-core-count"),
                                      kCFAllocatorDefault, 0));
        if (IORegistryEntryGetRegistryEntryID(service, &identifier) == KERN_SUCCESS &&
            [model isKindOfClass:[NSString class]]) {
            NSString *key = [NSString stringWithFormat:@"%llu", (unsigned long long)identifier];
            BOOL has_cores = [cores isKindOfClass:[NSNumber class]] && [cores unsignedIntValue] > 0;
            io_name_t class_name;
            BOOL apple = IOObjectGetClass(service, class_name) == KERN_SUCCESS &&
                strncmp(class_name, "AGX", 3) == 0;
            devices[key] = @{
                @"id": [@"ioreg:" stringByAppendingString:key],
                @"model": model,
                @"vendor": apple ? @"Apple" : @"unknown",
                @"compute_units": has_cores ? cores : (id)[NSNull null],
                @"compute_unit_kind": has_cores ? @"gpu_core" : (id)[NSNull null]
            };
        }
        IOObjectRelease(service);
    }
    IOObjectRelease(iterator);
    return devices;
}

char *mesh_apple_inventory(void) {
    @autoreleasepool {
        NSMutableDictionary *registry_devices = registry_gpus();
        NSArray<id<MTLDevice>> *devices = MTLCopyAllDevices();
        if (devices.count == 0) {
            id<MTLDevice> fallback = MTLCreateSystemDefaultDevice();
            if (fallback != nil) devices = @[fallback];
        }
        NSMutableArray *gpus = [NSMutableArray array];
        for (id<MTLDevice> device in devices) {
            NSMutableArray *families = [NSMutableArray array];
            MTLGPUFamily apple[] = {MTLGPUFamilyApple1, MTLGPUFamilyApple2, MTLGPUFamilyApple3,
                MTLGPUFamilyApple4, MTLGPUFamilyApple5, MTLGPUFamilyApple6, MTLGPUFamilyApple7,
                MTLGPUFamilyApple8};
            for (NSUInteger i = 0; i < sizeof(apple) / sizeof(apple[0]); ++i) {
                if ([device supportsFamily:apple[i]]) {
                    [families addObject:[NSString stringWithFormat:@"Apple%lu", (unsigned long)i + 1]];
                }
            }
            if (@available(macOS 14.0, *)) {
                if ([device supportsFamily:MTLGPUFamilyApple9]) {
                    [families addObject:@"Apple9"];
                }
            }
            NSString *registry = [NSString stringWithFormat:@"%llu", (unsigned long long)device.registryID];
            BOOL unified = device.hasUnifiedMemory;
            NSDictionary *registry_info = registry_devices[registry];
            [registry_devices removeObjectForKey:registry];
#if defined(__arm64__)
            NSString *vendor = @"Apple";
#else
            NSString *vendor = @"unknown";
#endif
            [gpus addObject:@{
                @"id": [@"metal:" stringByAppendingString:registry],
                @"model": device.name,
                @"vendor": vendor,
                @"backend": @"metal",
                @"selector": registry,
                @"compute_capability": families.count ? [families componentsJoinedByString:@","] : (id)[NSNull null],
                @"compute_units": registry_info[@"compute_units"] ?: (id)[NSNull null],
                @"compute_unit_kind": registry_info[@"compute_unit_kind"] ?: (id)[NSNull null],
                @"memory_bytes": [NSNull null],
                @"memory_budget_bytes": device.recommendedMaxWorkingSetSize ? @(device.recommendedMaxWorkingSetSize) : (id)[NSNull null],
                @"unified_memory": @(unified)
            }];
        }

        NSMutableDictionary *report = [NSMutableDictionary dictionary];
        if (registry_devices != nil || devices != nil) {
            NSArray *keys = [[registry_devices allKeys] sortedArrayUsingSelector:@selector(compare:)];
            for (NSString *key in keys) [gpus addObject:registry_devices[key]];
            report[@"gpus"] = gpus;
        }

        CFTypeRef sources = IOPSCopyPowerSourcesInfo();
        if (sources != NULL) {
            NSMutableDictionary *power = [NSMutableDictionary dictionary];
            CFStringRef source = IOPSGetProvidingPowerSourceType(sources);
            if (source != NULL) {
                NSString *name = (__bridge NSString *)source;
                if ([name isEqual:@kIOPSACPowerValue]) power[@"source"] = @"ac";
                else if ([name isEqual:@kIOPSBatteryPowerValue]) power[@"source"] = @"battery";
                else if ([name isEqual:@"UPS Power"]) power[@"source"] = @"ups";
            }
            CFArrayRef list = IOPSCopyPowerSourcesList(sources);
            if (list != NULL) {
                for (CFIndex i = 0; i < CFArrayGetCount(list); ++i) {
                    CFDictionaryRef raw = IOPSGetPowerSourceDescription(sources, CFArrayGetValueAtIndex(list, i));
                    NSDictionary *description = (__bridge NSDictionary *)raw;
                    if (![description[@kIOPSTypeKey] isEqual:@kIOPSInternalBatteryType]) continue;
                    NSNumber *maximum = description[@kIOPSMaxCapacityKey];
                    NSNumber *current = description[@kIOPSCurrentCapacityKey];
                    if (maximum.doubleValue > 0 && current != nil) {
                        power[@"battery_percent"] = @(100.0 * current.doubleValue / maximum.doubleValue);
                        break;
                    }
                }
                CFRelease(list);
            }
            CFRelease(sources);
            report[@"power"] = power;
        }

        NSArray *states = @[@"nominal", @"fair", @"serious", @"critical"];
        NSInteger state = NSProcessInfo.processInfo.thermalState;
        if (state >= 0 && state < (NSInteger)states.count) {
            report[@"thermal"] = @{@"state": states[state], @"sensors": @[]};
        }

        vm_statistics64_data_t vm;
        mach_msg_type_number_t count = HOST_VM_INFO64_COUNT;
        vm_size_t page_size = 0;
        mach_port_t host = mach_host_self();
        if (host_page_size(host, &page_size) == KERN_SUCCESS &&
            host_statistics64(host, HOST_VM_INFO64, (host_info64_t)&vm, &count) == KERN_SUCCESS) {
            report[@"available_memory_bytes"] = @(((uint64_t)vm.free_count + vm.inactive_count) * page_size);
        }
        mach_port_deallocate(mach_task_self(), host);

        NSData *json = [NSJSONSerialization dataWithJSONObject:report options:0 error:NULL];
        const char *data = [[[NSString alloc] initWithData:json encoding:NSUTF8StringEncoding] UTF8String];
        return data == NULL ? NULL : strdup(data);
    }
}

// Public Mach and Foundation/IOPowerSources interfaces only. No SMC, private
// IOReport keys, powermetrics subprocess, entitlements, or root requirement.
char *mesh_apple_telemetry(void) {
    @autoreleasepool {
        NSMutableDictionary *report = [NSMutableDictionary dictionary];
        host_cpu_load_info_data_t cpu;
        mach_msg_type_number_t count = HOST_CPU_LOAD_INFO_COUNT;
        mach_port_t host = mach_host_self();
        if (host_statistics(host, HOST_CPU_LOAD_INFO, (host_info_t)&cpu, &count) == KERN_SUCCESS) {
            uint64_t total = 0;
            for (int i = 0; i < CPU_STATE_MAX; ++i) total += cpu.cpu_ticks[i];
            report[@"cpu"] = @[@(total), @(cpu.cpu_ticks[CPU_STATE_IDLE])];
        }
        vm_statistics64_data_t vm;
        count = HOST_VM_INFO64_COUNT;
        if (host_statistics64(host, HOST_VM_INFO64, (host_info64_t)&vm, &count) == KERN_SUCCESS) {
            uint64_t free = (uint64_t)vm.free_count + vm.inactive_count;
            uint64_t total = free + vm.active_count + vm.wire_count + vm.compressor_page_count;
            if (total > 0) report[@"memory_occupancy"] = @(100.0 * (1.0 - (double)free / total));
        }
        mach_port_deallocate(mach_task_self(), host);
        report[@"thermal"] = @(NSProcessInfo.processInfo.thermalState);
        CFTypeRef sources = IOPSCopyPowerSourcesInfo();
        if (sources != NULL) {
            CFStringRef source = IOPSGetProvidingPowerSourceType(sources);
            if (source != NULL) {
                NSString *name = (__bridge NSString *)source;
                if ([name isEqual:@kIOPSACPowerValue]) report[@"source"] = @"ac";
                else if ([name isEqual:@kIOPSBatteryPowerValue]) report[@"source"] = @"battery";
                else if ([name isEqual:@"UPS Power"]) report[@"source"] = @"ups";
            }
            CFArrayRef list = IOPSCopyPowerSourcesList(sources);
            if (list != NULL) {
                for (CFIndex i = 0; i < CFArrayGetCount(list); ++i) {
                    NSDictionary *d = (__bridge NSDictionary *)IOPSGetPowerSourceDescription(sources, CFArrayGetValueAtIndex(list, i));
                    if (![d[@kIOPSTypeKey] isEqual:@kIOPSInternalBatteryType]) continue;
                    NSNumber *maximum = d[@kIOPSMaxCapacityKey];
                    NSNumber *current = d[@kIOPSCurrentCapacityKey];
                    if (maximum.doubleValue > 0 && current != nil) report[@"battery_percent"] = @(100.0 * current.doubleValue / maximum.doubleValue);
                    NSString *state = d[@kIOPSPowerSourceStateKey];
                    NSNumber *charging = d[@kIOPSIsChargingKey];
                    if ([charging isKindOfClass:NSNumber.class] && charging.boolValue) {
                        report[@"battery_state"] = @"charging";
                    } else if ([state isEqual:@kIOPSBatteryPowerValue]) {
                        report[@"battery_state"] = @"discharging";
                    } else if ([charging isKindOfClass:NSNumber.class]) {
                        report[@"battery_state"] = @"not-charging";
                    }
                    break;
                }
                CFRelease(list);
            }
            CFRelease(sources);
        }
        NSData *json = [NSJSONSerialization dataWithJSONObject:report options:0 error:NULL];
        const char *data = [[[NSString alloc] initWithData:json encoding:NSUTF8StringEncoding] UTF8String];
        return data == NULL ? NULL : strdup(data);
    }
}
